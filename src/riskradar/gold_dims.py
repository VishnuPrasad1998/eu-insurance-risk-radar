"""Gold dimensions (Doc 1 section 5): 8 conformed dimensions for the star schema and Power BI.

  dim_country          EEA-38 + euro area (EA) + EEA aggregate + the 9 non-EEA RFR curves
  dim_date             one row per calendar day 1980-01-01 .. 31 Dec of the current year
  dim_undertaking_type Life, Non-Life, Other, All, Not published
  dim_item             157 EIOPA items with section, item_label, business_line, is_header (C3-C5)
  dim_hazard           4 weather/climate hazards, mapped to the SDG loss dimensions
  dim_series           the 2 ECB series
  dim_document         the 2 PDFs (FSR June 2026, SQ accompanying note)
  dim_risk_theme       curated themes for the GenAI layer, each linked to one KPI
"""
import re
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from riskradar.config import Config
from riskradar.dq import Check, run_checks
from riskradar.gold_common import gold, sync
from riskradar.items import build_items

S = "silver"

# --------------------------------------------------------------------------- curated seeds (small, reviewed by hand)
# RFR curves that are not an EEA-38 country: key = Eurostat-style code (like EL for Greece, UK for United Kingdom)
EXTRA_GEOS = [  # key, name, eiopa_name, rfr_column, eurostat_geo, geo_type
    ("EA", "Euro area", None, "Euro", "EA20", "currency_area"),
    ("EEA", "EEA (EIOPA aggregate)", "EEA", None, None, "aggregate"),
    ("UK", "United Kingdom", None, "United Kingdom", "UK", "non_eea_country"),
    ("US", "United States", None, "United States", "US", "non_eea_country"),
    ("JP", "Japan", None, "Japan", "JP", "non_eea_country"),
    ("CA", "Canada", None, "Canada", "CA", "non_eea_country"),
    ("AU", "Australia", None, "Australia", "AU", "non_eea_country"),
    ("CN", "China", None, "China", "CN", "non_eea_country"),
    ("HK", "Hong Kong", None, "Hong Kong", "HK", "non_eea_country"),
    ("TW", "Taiwan", None, "Taiwan", "TW", "non_eea_country"),
    ("CO", "Colombia", None, "Colombia", "CO", "non_eea_country"),
]
UNDERTAKING_KEYS = {"Life undertakings": "life", "Non-Life undertakings": "non_life", "Other undertakings": "other",
                    "All undertaking types": "all", "Undertaking type not published": "not_published"}
HAZARD_INFO = {  # hazard_key -> (label, SDG dimension)
    "meteorological": ("Meteorological (storms)", "LOSS_MET"),
    "hydrological": ("Hydrological (floods)", "LOSS_HYD"),
    "climatological_heatwaves": ("Climatological – heatwaves", "LOSS_CLIM"),
    "climatological_other": ("Climatological – other (drought, wildfire, cold)", "LOSS_CLIM"),
}
RISK_THEMES = [  # theme_key, label, description (used later in the GenAI prompt), linked KPI, why that KPI
    ("natcat_climate", "Natural catastrophes & climate", "Floods, storms, heat, wildfires; climate change and the protection gap",
     "K3", "Protection gap % measures the uninsured share of these losses"),
    ("interest_rates", "Interest rates", "Level and shape of the yield curve, UFR, reinvestment and duration risk",
     "K19", "EIOPA euro risk-free curve level and slope"),
    ("inflation", "Inflation", "Claims and cost inflation, HICP, wage and repair costs",
     "K18", "Inflation shows up first in the net loss / combined ratio"),
    ("market_volatility", "Market volatility", "Equity prices, credit spreads, asset valuations, market corrections",
     "K14", "Quarter-on-quarter SCR ratio change around market shocks"),
    ("sovereign_credit", "Sovereign risk", "Government bond yields and sovereign spreads, sovereign downgrades, "
     "the link between sovereigns, banks and insurers", "K20", "Spread of EIOPA 10y risk-free vs ECB AAA 10y"),
    ("private_markets", "Private markets", "Private credit, private equity, alternative and illiquid assets, "
     "valuation uncertainty, hidden leverage", None, "No KPI in the model measures private-market exposure; "
     "shown as text only (Doc 1 section 11.2)"),
    ("liquidity", "Liquidity", "Liquidity needs, margin calls, lapses and surrenders",
     "K13", "Closest capital-adequacy measure; liquidity is not reported in the SQ statistics"),
    ("reinsurance", "Reinsurance", "Reinsurance pricing, capacity, retention and availability",
     "K9", "Catastrophe burden on premium depends on what is ceded"),
    ("cyber_ai", "Cyber & AI", "Cyber attacks, IT outages, AI and digitalisation risks",
     "K10", "Cyber accumulation is a catastrophe-type loss to capital"),
    ("geopolitical", "Geopolitical", "Geopolitical tension, war, sanctions, trade fragmentation",
     "K14", "Shock-driven moves in the SCR ratio"),
    ("underwriting_profitability", "Underwriting & profitability", "Premium growth, pricing, underwriting results",
     "K18", "Net combined ratio"),
]

# --------------------------------------------------------------------------- DDL (informational PRIMARY KEYs for the model)
DDL = {
    "dim_country": """
CREATE TABLE IF NOT EXISTS {table} (
  country_key STRING NOT NULL COMMENT 'Conformed key: EEA ISO code (EL = Greece), EA = euro area, EEA = EIOPA aggregate',
  country_name STRING, geo_type STRING COMMENT 'eea_country, currency_area, aggregate, non_eea_country',
  eiopa_name STRING COMMENT 'Reporting country in EIOPA files', rfr_column STRING COMMENT 'Column header in EIOPA RFR sheets',
  eurostat_geo STRING COMMENT 'Eurostat geo code', is_eea38 BOOLEAN, is_eea32 BOOLEAN, is_eu27 BOOLEAN,
  _row_hash STRING, _loaded_at TIMESTAMP,
  CONSTRAINT dim_country_pk PRIMARY KEY (country_key)
) COMMENT 'Conformed geography dimension'""",
    "dim_date": """
CREATE TABLE IF NOT EXISTS {table} (
  date_key INT NOT NULL COMMENT 'yyyymmdd', date DATE, year INT, quarter INT,
  quarter_label STRING COMMENT 'YYYY Qn, the spelling EIOPA uses', month INT, month_label STRING COMMENT 'YYYY-MM',
  is_month_end BOOLEAN, is_quarter_end BOOLEAN, is_year_end BOOLEAN,
  _row_hash STRING, _loaded_at TIMESTAMP,
  CONSTRAINT dim_date_pk PRIMARY KEY (date_key)
) COMMENT 'Calendar day dimension, 1980 to the end of the current year'""",
    "dim_undertaking_type": """
CREATE TABLE IF NOT EXISTS {table} (
  undertaking_type_key STRING NOT NULL, undertaking_type STRING COMMENT 'As published by EIOPA',
  is_total_row BOOLEAN COMMENT 'TRUE for All undertaking types: never add it to the other rows',
  _row_hash STRING, _loaded_at TIMESTAMP,
  CONSTRAINT dim_undertaking_type_pk PRIMARY KEY (undertaking_type_key)
) COMMENT 'EIOPA undertaking types'""",
    "dim_item": """
CREATE TABLE IF NOT EXISTS {table} (
  item_key STRING NOT NULL COMMENT 'template|item_code (C3)', template STRING, item_code STRING,
  item_name STRING COMMENT 'As published; never join on it (C4)', section STRING COMMENT 'Nearest heading above (C4)',
  parent_item STRING COMMENT 'Disambiguates repeated names such as Best Estimate', item_label STRING COMMENT 'Unique label for reports',
  business_line STRING COMMENT 'Life / Non-Life for S.05.01', is_header BOOLEAN COMMENT 'Section heading (C5)',
  has_data BOOLEAN COMMENT 'FALSE if EIOPA never publishes a value for this item',
  _row_hash STRING, _loaded_at TIMESTAMP,
  CONSTRAINT dim_item_pk PRIMARY KEY (item_key)
) COMMENT 'EIOPA template items'""",
    "dim_hazard": """
CREATE TABLE IF NOT EXISTS {table} (
  hazard_key STRING NOT NULL, hazard_label STRING, catdat_column STRING COMMENT 'Column header in CATDAT Coutry_type',
  sdg_dimension STRING COMMENT 'SDG 13_40 loss dimension', _row_hash STRING, _loaded_at TIMESTAMP,
  CONSTRAINT dim_hazard_pk PRIMARY KEY (hazard_key)
) COMMENT 'Weather- and climate-related hazard types'""",
    "dim_series": """
CREATE TABLE IF NOT EXISTS {table} (
  series_key STRING NOT NULL, title STRING, unit STRING, frequency STRING, compounding STRING,
  source_key STRING COMMENT 'ECB dataflow (YC, ICP)', _row_hash STRING, _loaded_at TIMESTAMP,
  CONSTRAINT dim_series_pk PRIMARY KEY (series_key)
) COMMENT 'ECB market series'""",
    "dim_document": """
CREATE TABLE IF NOT EXISTS {table} (
  doc_id STRING NOT NULL, file_name STRING, title STRING, publisher STRING, published_on DATE,
  published_on_source STRING COMMENT 'text = date printed on page 1, pdf_metadata = PDF creation date',
  n_pages INT, _row_hash STRING, _loaded_at TIMESTAMP,
  CONSTRAINT dim_document_pk PRIMARY KEY (doc_id)
) COMMENT 'Source documents for the GenAI layer'""",
    "dim_risk_theme": """
CREATE TABLE IF NOT EXISTS {table} (
  theme_key STRING NOT NULL, theme_label STRING, description STRING COMMENT 'Definition given to the LLM',
  linked_kpi STRING COMMENT 'KPI id from Doc 1 (K1-K20)', link_rationale STRING,
  _row_hash STRING, _loaded_at TIMESTAMP,
  CONSTRAINT dim_risk_theme_pk PRIMARY KEY (theme_key)
) COMMENT 'Curated risk themes for the GenAI theme extraction'""",
}
KEYS = {"dim_country": ["country_key"], "dim_date": ["date_key"], "dim_undertaking_type": ["undertaking_type_key"],
        "dim_item": ["item_key"], "dim_hazard": ["hazard_key"], "dim_series": ["series_key"],
        "dim_document": ["doc_id"], "dim_risk_theme": ["theme_key"]}


def _s(cfg: Config, name: str) -> str:
    return f"{cfg.catalog}.{S}.{name}"


# --------------------------------------------------------------------------- builders
def build_country(spark: SparkSession, cfg: Config) -> DataFrame:
    ref = spark.table(_s(cfg, "country_ref")).select(
        "country_key", "country_name", F.lit("eea_country").alias("geo_type"), "eiopa_name", "rfr_column",
        "eurostat_geo", "is_eea38", "is_eea32", "is_eu27")
    extra = spark.createDataFrame(EXTRA_GEOS, "country_key STRING, country_name STRING, eiopa_name STRING, "
                                              "rfr_column STRING, eurostat_geo STRING, geo_type STRING")
    extra = extra.select("country_key", "country_name", "geo_type", "eiopa_name", "rfr_column", "eurostat_geo",
                         F.lit(False).alias("is_eea38"), F.lit(False).alias("is_eea32"), F.lit(False).alias("is_eu27"))
    return ref.unionByName(extra)


def build_date(spark: SparkSession) -> DataFrame:
    d = spark.sql("SELECT explode(sequence(DATE'1980-01-01', make_date(year(current_date()), 12, 31))) AS date")
    return d.select(
        F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"), "date",
        F.year("date").alias("year"), F.quarter("date").alias("quarter"),
        F.format_string("%d Q%d", F.year("date"), F.quarter("date")).alias("quarter_label"),
        F.month("date").alias("month"), F.date_format("date", "yyyy-MM").alias("month_label"),
        (F.col("date") == F.last_day("date")).alias("is_month_end"),
        ((F.col("date") == F.last_day("date")) & (F.month("date") % 3 == 0)).alias("is_quarter_end"),
        ((F.month("date") == 12) & (F.dayofmonth("date") == 31)).alias("is_year_end"))


def build_undertaking_type(spark: SparkSession, cfg: Config) -> DataFrame:
    types = [r[0] for r in spark.table(_s(cfg, "eiopa_sq_observation")).where("undertaking_type IS NOT NULL")
             .select("undertaking_type").distinct().collect()]
    rows = [(UNDERTAKING_KEYS.get(t, re.sub(r"[^a-z0-9]+", "_", t.lower()).strip("_")), t) for t in types]
    return (spark.createDataFrame(rows, "undertaking_type_key STRING, undertaking_type STRING")
                 .withColumn("is_total_row", F.col("undertaking_type_key") == "all"))


def build_item(spark: SparkSession, cfg: Config) -> DataFrame:
    rows = (spark.table(_s(cfg, "eiopa_sq_observation"))
                 .groupBy("template", "item_code")
                 .agg(F.first("item_name").alias("item_name"), F.first("business_type").alias("business_line"),
                      F.max(F.col("value").isNotNull()).alias("has_value"))
                 .collect())
    items = build_items([dict(template=r.template, item_code=r.item_code, item_name=r.item_name,
                              business_line=r.business_line, never_populated=not r.has_value) for r in rows])
    return spark.createDataFrame(items, "item_key STRING, template STRING, item_code STRING, item_name STRING, "
                                        "section STRING, parent_item STRING, item_label STRING, business_line STRING, "
                                        "is_header BOOLEAN, has_data BOOLEAN")


def build_hazard(spark: SparkSession, cfg: Config) -> DataFrame:
    rows = (spark.table(_s(cfg, "catdat_country_hazard")).select("hazard_key", "hazard_label").distinct().collect())
    data = [(r.hazard_key, HAZARD_INFO[r.hazard_key][0], r.hazard_label, HAZARD_INFO[r.hazard_key][1]) for r in rows]
    return spark.createDataFrame(data, "hazard_key STRING, hazard_label STRING, catdat_column STRING, sdg_dimension STRING")


def build_series(spark: SparkSession, cfg: Config) -> DataFrame:
    w = Window.partitionBy("series_key").orderBy(F.col("obs_date").desc())
    return (spark.table(_s(cfg, "ecb_observation")).withColumn("_rn", F.row_number().over(w)).where("_rn = 1")
                 .select("series_key", "title", "unit", "frequency", "compounding",
                         F.split("series_key", r"\.")[0].alias("source_key")))


DATE_IN_TEXT = re.compile(r"\b(\d{1,2}\s+(?:January|February|March|April|May|June|July|August|September|October|"
                          r"November|December)\s+\d{4})\b")


def _pdf_creation_date(path: str):
    """PDF /CreationDate (D:20260928095218+01'00') -> date, read from the landing volume."""
    from datetime import date
    from pypdf import PdfReader
    meta = PdfReader(path.replace("dbfs:", "")).metadata
    raw = (meta or {}).get("/CreationDate")
    m = re.match(r"D:(\d{4})(\d{2})(\d{2})", str(raw or ""))
    return date(int(m[1]), int(m[2]), int(m[3])) if m else None


def build_document(spark: SparkSession, cfg: Config) -> DataFrame:
    from datetime import datetime
    pages = spark.table(_s(cfg, "doc_page"))
    files = spark.table(f"{cfg.catalog}.bronze.pdf_files").where("pages_extracted")
    rows = []
    for d in (pages.where("page_num = 1").select("file_name", "page_count", "text_clean", "source").collect()):
        f = files.where(F.col("file_name") == d.file_name).orderBy(F.col("_ingest_date").desc()).first()
        first_line = next((ln.strip() for ln in d.text_clean.splitlines() if ln.strip()), None)
        m = DATE_IN_TEXT.search(d.text_clean)
        if m:
            published, how = datetime.strptime(m.group(1), "%d %B %Y").date(), "text"
        else:
            published, how = _pdf_creation_date(f["_source_file"]), "pdf_metadata"
        rows.append((re.sub(r"[^a-z0-9]+", "_", Path(d.file_name).stem.lower()).strip("_"), d.file_name,
                     f.pdf_title or first_line, "EIOPA", published, how, d.page_count))
    return spark.createDataFrame(rows, "doc_id STRING, file_name STRING, title STRING, publisher STRING, "
                                       "published_on DATE, published_on_source STRING, n_pages INT")


def build_risk_theme(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame(RISK_THEMES, "theme_key STRING, theme_label STRING, description STRING, "
                                              "linked_kpi STRING, link_rationale STRING")


def build(spark: SparkSession, cfg: Config) -> dict:
    return {"dim_country": build_country(spark, cfg), "dim_date": build_date(spark),
            "dim_undertaking_type": build_undertaking_type(spark, cfg), "dim_item": build_item(spark, cfg),
            "dim_hazard": build_hazard(spark, cfg), "dim_series": build_series(spark, cfg),
            "dim_document": build_document(spark, cfg), "dim_risk_theme": build_risk_theme(spark)}


def merge(spark: SparkSession, cfg: Config, frames: dict) -> dict:
    return {gold(cfg, n): sync(spark, df, gold(cfg, n), KEYS[n], DDL[n]) for n, df in frames.items()}


# --------------------------------------------------------------------------- checks (incl. referential integrity)
def checks(cfg: Config) -> dict:
    c = cfg.catalog
    return {
        "dim_country": [
            Check("pk_unique", "SELECT count(*) - count(DISTINCT country_key) FROM {t}"),
            Check("49_rows", "SELECT abs(count(*) - 49) FROM {t}", 0, "warn"),
            Check("every_eiopa_country_mapped", f"SELECT count(DISTINCT reporting_country) FROM {c}.silver.eiopa_sq_observation "
                  f"WHERE reporting_country NOT IN (SELECT eiopa_name FROM {{t}} WHERE eiopa_name IS NOT NULL)"),
            Check("every_rfr_curve_mapped", f"SELECT count(DISTINCT rfr_column) FROM {c}.silver.rfr_curve_param "
                  f"WHERE rfr_column NOT IN (SELECT rfr_column FROM {{t}} WHERE rfr_column IS NOT NULL)"),
            Check("every_catdat_country_mapped", f"SELECT count(DISTINCT country_key) FROM {c}.silver.catdat_country_year "
                  f"WHERE country_key NOT IN (SELECT country_key FROM {{t}})"),
        ],
        "dim_date": [
            Check("pk_unique", "SELECT count(*) - count(DISTINCT date_key) FROM {t}"),
            Check("no_gaps", "SELECT datediff(max(date), min(date)) + 1 - count(*) FROM {t}"),
            Check("four_quarter_ends_per_year", "SELECT count(*) FROM (SELECT year FROM {t} GROUP BY year "
                  "HAVING count_if(is_quarter_end) <> 4)"),
        ],
        "dim_undertaking_type": [
            Check("five_types", "SELECT abs(count(*) - 5) FROM {t}"),
            Check("one_total_row", "SELECT abs(count_if(is_total_row) - 1) FROM {t}"),
        ],
        "dim_item": [
            Check("157_items", "SELECT abs(count(*) - 157) FROM {t}", 0, "warn"),
            Check("label_unique", "SELECT count(*) - count(DISTINCT template, coalesce(business_line, '-'), item_label) FROM {t}"),
            Check("one_name_per_code", f"SELECT count(*) FROM (SELECT template, item_code FROM {c}.silver.eiopa_sq_observation "
                  f"GROUP BY ALL HAVING count(DISTINCT item_name) > 1)"),
            Check("ten_headings", "SELECT abs(count_if(is_header) - 10) FROM {t}", 0, "warn"),
        ],
        "dim_hazard": [Check("four_hazards", "SELECT abs(count(*) - 4) FROM {t}")],
        "dim_series": [Check("two_series", "SELECT abs(count(*) - 2) FROM {t}")],
        "dim_document": [Check("dates_found", "SELECT count(*) FROM {t} WHERE published_on IS NULL")],
        "dim_risk_theme": [Check("kpi_id_valid", "SELECT count(*) FROM {t} WHERE linked_kpi IS NOT NULL "
                            "AND NOT linked_kpi RLIKE '^K([1-9]|1[0-9]|20)$'"),
                    Check("eleven_themes", "SELECT abs(count(*) - 11) FROM {t}", 0, "warn")],
    }


def run(spark: SparkSession, cfg: Config) -> dict:
    counts = merge(spark, cfg, build(spark, cfg))
    for name, chk in checks(cfg).items():
        run_checks(spark, cfg, gold(cfg, name), chk)
    return counts