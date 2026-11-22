"""Silver for the EEA climate-loss workbooks (Doc 1 rules C11-C13) and the country reference.

All four tables are read from bronze.excel_cells:
  silver.country_ref          CATDAT sheet 'ISO'          one row per EEA-38 country + the name used by each source
  silver.catdat_country_year  CATDAT sheet 'Country_year' one row per country x year (losses, fatalities)
  silver.catdat_country_hazard CATDAT sheet 'Coutry_type' one row per country x hazard (1980-2024 total)
  silver.sdg_climate_loss     SDG 13_40 CSV inside the zip one row per loss type x geo x year
Headers are found by marker text and columns by header name, never by position (C2, C9 style).
"""
from pyspark.sql import DataFrame, SparkSession, functions as F

from riskradar.config import Config
from riskradar.dq import Check, run_checks

CATDAT_SCOPE = "Weather- and climate related extremes"   # C11: one hazard scope ...
CATDAT_PRICE_LEVEL = "2024"                              # ... and one price level
CATEGORIES = {"Total losses": "total_loss_meur", "Insured losses": "insured_loss_meur", "Fatalities": "fatalities"}
# hazard columns of the 'Coutry_type' sheet (sic: EEA's sheet name) -> hazard_key; geotechnical is outside scope C11
HAZARDS = {"meteorological": "meteorological", "hydrological": "hydrological",
           "Climatological (other)": "climatological_other", "climatological (heatwaves)": "climatological_heatwaves"}


# ------------------------------------------------------------------ generic helpers for cell dumps
def newest_cells(spark: SparkSession, cfg: Config, source: str, sheet: str, member_like: str = "%") -> DataFrame:
    """Cells of one sheet from the newest distinct content of a source."""
    c = (spark.table(f"{cfg.catalog}.bronze.excel_cells")
              .where((F.col("source") == source) & (F.col("sheet") == sheet)
                     & F.coalesce(F.col("member"), F.lit("")).like(member_like)))
    newest = (c.groupBy("content_sha256").agg(F.max("_ingest_date").alias("_d"))
                .orderBy(F.col("_d").desc()).limit(1))
    return c.join(newest.select("content_sha256"), "content_sha256")


def below_header(cells: DataFrame, marker: str) -> tuple[DataFrame, set]:
    """((row_idx, header, value, ...) for every cell under the header row containing `marker`, header names)."""
    hdr_row = cells.where(F.trim("value") == marker).agg(F.min("row_idx")).first()[0]
    if hdr_row is None:
        raise ValueError(f"Header marker '{marker}' not found")
    headers = cells.where(F.col("row_idx") == hdr_row).select("col_idx", F.trim("value").alias("header"))
    long = (cells.where(F.col("row_idx") > hdr_row)
                 .join(headers, "col_idx")
                 .select("row_idx", "header", F.trim("value").alias("value"),
                         "member", "content_sha256", "_ingest_date"))
    return long, {r["header"] for r in headers.collect()}


def pick(long: DataFrame, found: set, cols: dict) -> DataFrame:
    """One row per row_idx with the requested header columns (missing header -> error, rule C2)."""
    missing = [h for h in cols if h not in found]
    if missing:
        raise ValueError(f"Expected columns {missing} not found; headers are {sorted(found)}")
    return (long.groupBy("row_idx", "member", "content_sha256", "_ingest_date")
                .agg(*[F.max(F.when(F.col("header") == h, F.col("value"))).alias(n) for h, n in cols.items()]))


def _finish(df: DataFrame, business: list[str]) -> DataFrame:
    return (df.withColumn("_row_hash", F.sha2(F.to_json(F.struct(*business)), 256))
              .withColumn("_loaded_at", F.current_timestamp()))


# ------------------------------------------------------------------ country reference
def build_country_ref(spark: SparkSession, cfg: Config) -> DataFrame:
    long, found = below_header(newest_cells(spark, cfg, "eea_catdat", "ISO"), "ISO2")
    iso = pick(long, found, {"ISO2": "iso2", "Name": "name", "member and collaborating": "eea38",
                      "member": "eea32", "EU": "eu27"})
    name = F.trim(F.regexp_replace("name", r"\*", ""))            # 'Kosovo*' -> 'Kosovo' (footnote mark)
    df = (iso.where(F.col("eea38") == "EEA-38")                   # the sheet holds 3 lists; the first is EEA-38
             .select(F.trim("iso2").alias("country_key"),         # C13: 'Switzerland ' has a trailing space
                     name.alias("country_name"),
                     F.lit(True).alias("is_eea38"),
                     F.coalesce(F.col("eea32") == "EEA-32", F.lit(False)).alias("is_eea32"),
                     F.coalesce(F.col("eu27") == "EU-27", F.lit(False)).alias("is_eu27"),
                     F.upper(name).alias("eiopa_name"),           # EIOPA: 'GERMANY'
                     name.alias("rfr_column"),                    # RFR sheet header: 'Germany'
                     F.trim("iso2").alias("eurostat_geo"),        # Eurostat uses the same codes (EL = Greece)
                     F.col("member").alias("source_member"), "content_sha256", "_ingest_date"))
    return _finish(df, ["country_name", "is_eea32", "is_eu27"])


# ------------------------------------------------------------------ CATDAT country x year
def build_catdat(spark: SparkSession, cfg: Config) -> DataFrame:
    long, found = below_header(newest_cells(spark, cfg, "eea_catdat", "Country_year"), "Data Source")
    ids = pick(long, found, {"Hazard Type": "hazard", "price level": "price_level", "Category": "category",
                      "ISO2": "iso2", "Name": "name"})
    ids = ids.where((F.col("hazard") == CATDAT_SCOPE) & (F.col("price_level") == CATDAT_PRICE_LEVEL))   # C11
    years = long.where(F.col("header").rlike(r"^\d{4}$")).select("row_idx", F.col("header").cast("int").alias("year"),
                                                                 F.col("value").try_cast("double").alias("v"))
    # every country x year x category, also where the cell is blank (a blank cell is absent from the dump)
    grid = ids.join(long.where(F.col("header").rlike(r"^\d{4}$")).select(F.col("header").cast("int").alias("year"))
                        .distinct(), how="cross")
    cell = grid.join(years, ["row_idx", "year"], "left")
    wide = (cell.groupBy(F.trim("iso2").alias("country_key"), F.trim("name").alias("country_name"), "year",
                         "member", "content_sha256", "_ingest_date")
                .agg(*[F.max(F.when(F.col("category") == c, F.col("v"))).alias(n) for c, n in CATEGORIES.items()]))
    df = (wide.withColumn("total_loss_blank", F.col("total_loss_meur").isNull())
              .withColumn("insured_loss_blank", F.col("insured_loss_meur").isNull())
              .withColumn("total_loss_meur", F.coalesce("total_loss_meur", F.lit(0.0)))      # C12: proven by SDG
              .withColumn("insured_loss_meur", F.coalesce("insured_loss_meur", F.lit(0.0)))  # (check below)
              .withColumn("country_name", F.trim(F.regexp_replace("country_name", r"\*", "")))
              .withColumn("hazard_scope", F.lit(CATDAT_SCOPE))
              .withColumn("price_level", F.lit(int(CATDAT_PRICE_LEVEL)))
              .withColumnRenamed("member", "source_member"))
    return _finish(df, ["total_loss_meur", "insured_loss_meur", "fatalities", "total_loss_blank",
                        "insured_loss_blank"]).select(
        "country_key", "year", "country_name", "total_loss_meur", "insured_loss_meur", "fatalities",
        "total_loss_blank", "insured_loss_blank", "hazard_scope", "price_level",
        "source_member", "content_sha256", "_ingest_date", "_row_hash", "_loaded_at")


# ------------------------------------------------------------------ CATDAT country x hazard
def build_catdat_hazard(spark: SparkSession, cfg: Config) -> DataFrame:
    long, found = below_header(newest_cells(spark, cfg, "eea_catdat", "Coutry_type"), "Data Source")
    ids = pick(long, found, {"Hazard Type": "hazard", "price level": "price_level", "Category": "category",
                             "ISO2": "iso2", "Name": "name"})
    ids = ids.where((F.col("hazard") == CATDAT_SCOPE) & (F.col("price_level") == CATDAT_PRICE_LEVEL))   # C11
    missing = [h for h in HAZARDS if h not in found]
    if missing:
        raise ValueError(f"Hazard columns {missing} not found; headers are {sorted(found)}")
    hazards = spark.createDataFrame(list(HAZARDS.items()), "hazard_label STRING, hazard_key STRING")
    vals = (long.where(F.col("header").isin(*HAZARDS))
                .select("row_idx", F.col("header").alias("hazard_label"), F.col("value").try_cast("double").alias("v")))
    cell = ids.crossJoin(hazards).join(vals, ["row_idx", "hazard_label"], "left")     # grid: blanks become NULL
    wide = (cell.groupBy(F.trim("iso2").alias("country_key"), "hazard_key", "hazard_label",
                         "member", "content_sha256", "_ingest_date")
                .agg(*[F.max(F.when(F.col("category") == c, F.col("v"))).alias(n) for c, n in CATEGORIES.items()]))
    df = (wide.withColumn("total_loss_blank", F.col("total_loss_meur").isNull())
              .withColumn("total_loss_meur", F.coalesce("total_loss_meur", F.lit(0.0)))      # C12
              .withColumn("insured_loss_meur", F.coalesce("insured_loss_meur", F.lit(0.0)))
              .withColumn("period", F.lit("1980-2024"))
              .withColumn("hazard_scope", F.lit(CATDAT_SCOPE))
              .withColumn("price_level", F.lit(int(CATDAT_PRICE_LEVEL)))
              .withColumnRenamed("member", "source_member"))
    return _finish(df, ["total_loss_meur", "insured_loss_meur", "fatalities", "total_loss_blank"]).select(
        "country_key", "hazard_key", "hazard_label", "total_loss_meur", "insured_loss_meur", "fatalities",
        "total_loss_blank", "period", "hazard_scope", "price_level",
        "source_member", "content_sha256", "_ingest_date", "_row_hash", "_loaded_at")


# ------------------------------------------------------------------ SDG 13_40 (tidy CSV inside the zip)
def build_sdg(spark: SparkSession, cfg: Config) -> DataFrame:
    long, found = below_header(newest_cells(spark, cfg, "eea_sdg", "csv", "%.csv"), "obs_value")
    t = pick(long, found, {"dimension": "loss_type", "dimension_label": "loss_type_label", "unit": "unit",
                    "unit_label": "unit_label", "geo": "geo", "geo_label": "geo_label", "time": "time",
                    "obs_value": "obs_value", "obs_status": "obs_status"})
    df = t.select("loss_type", "geo", F.col("time").try_cast("int").alias("year"), "loss_type_label", "geo_label",
                  "unit", "unit_label",
                  F.col("obs_value").try_cast("double").alias("value_meur"),     # blank stays NULL here
                  "obs_status", F.col("member").alias("source_member"), "content_sha256", "_ingest_date")
    return _finish(df, ["value_meur", "obs_status", "loss_type_label", "geo_label"])


# ------------------------------------------------------------------ DDL, MERGE, checks
DDL = {
    "country_ref": """
CREATE TABLE IF NOT EXISTS {table} (
  country_key STRING NOT NULL COMMENT 'Conformed country key = code on the EEA ISO sheet (Eurostat style, EL = Greece)',
  country_name STRING, is_eea38 BOOLEAN, is_eea32 BOOLEAN, is_eu27 BOOLEAN,
  eiopa_name STRING COMMENT 'Name in EIOPA files (upper case)',
  rfr_column STRING COMMENT 'Column header in the EIOPA RFR sheets',
  eurostat_geo STRING COMMENT 'Eurostat geo code',
  source_member STRING, content_sha256 STRING, _ingest_date DATE, _row_hash STRING, _loaded_at TIMESTAMP
) TBLPROPERTIES (delta.enableChangeDataFeed = true)""",
    "catdat_country_year": """
CREATE TABLE IF NOT EXISTS {table} (
  country_key STRING NOT NULL, year INT NOT NULL, country_name STRING,
  total_loss_meur DOUBLE COMMENT 'Economic loss, million EUR, 2024 prices; blank published cell -> 0 (C12)',
  insured_loss_meur DOUBLE COMMENT 'Insured loss, million EUR, 2024 prices; blank -> 0 (C12)',
  fatalities DOUBLE COMMENT 'Blank stays NULL: no second source proves blank = 0',
  total_loss_blank BOOLEAN COMMENT 'TRUE where the published total-loss cell was blank',
  insured_loss_blank BOOLEAN,
  hazard_scope STRING, price_level INT,
  source_member STRING, content_sha256 STRING, _ingest_date DATE, _row_hash STRING, _loaded_at TIMESTAMP
) CLUSTER BY AUTO TBLPROPERTIES (delta.enableChangeDataFeed = true)""",
    "catdat_country_hazard": """
CREATE TABLE IF NOT EXISTS {table} (
  country_key STRING NOT NULL, hazard_key STRING NOT NULL COMMENT 'meteorological, hydrological, climatological_other, climatological_heatwaves',
  hazard_label STRING COMMENT 'Column header as published',
  total_loss_meur DOUBLE COMMENT 'Sum 1980-2024, million EUR, 2024 prices; blank -> 0 (C12)',
  insured_loss_meur DOUBLE, fatalities DOUBLE COMMENT 'Blank stays NULL',
  total_loss_blank BOOLEAN, period STRING, hazard_scope STRING, price_level INT,
  source_member STRING, content_sha256 STRING, _ingest_date DATE, _row_hash STRING, _loaded_at TIMESTAMP
) TBLPROPERTIES (delta.enableChangeDataFeed = true)""",
    "sdg_climate_loss": """
CREATE TABLE IF NOT EXISTS {table} (
  loss_type STRING NOT NULL COMMENT 'LOSS = all, LOSS_MET / LOSS_HYD / LOSS_CLIM = meteorological / hydrological / climatological',
  geo STRING NOT NULL, year INT NOT NULL,
  loss_type_label STRING, geo_label STRING, unit STRING, unit_label STRING,
  value_meur DOUBLE COMMENT 'Million EUR, 2024 prices; NULL where SDG publishes no value',
  obs_status STRING,
  source_member STRING, content_sha256 STRING, _ingest_date DATE, _row_hash STRING, _loaded_at TIMESTAMP
) CLUSTER BY AUTO TBLPROPERTIES (delta.enableChangeDataFeed = true)""",
}
GRAIN = {"country_ref": ["country_key"], "catdat_country_year": ["country_key", "year"],
         "catdat_country_hazard": ["country_key", "hazard_key"], "sdg_climate_loss": ["loss_type", "geo", "year"]}

MERGE_SQL = """
MERGE INTO {target} AS t
USING {{source}} AS s
ON {on}
WHEN MATCHED AND t._row_hash <> s._row_hash THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE THEN DELETE
"""


def table(cfg: Config, name: str) -> str:
    return f"{cfg.catalog}.silver.{name}"


def build(spark: SparkSession, cfg: Config) -> dict:
    return {"country_ref": build_country_ref(spark, cfg),
            "catdat_country_year": build_catdat(spark, cfg),
            "catdat_country_hazard": build_catdat_hazard(spark, cfg),
            "sdg_climate_loss": build_sdg(spark, cfg)}


def merge(spark: SparkSession, cfg: Config, frames: dict) -> dict:
    """Full snapshot per table (the newest workbook is the complete truth). An empty source aborts."""
    out = {}
    for name, df in frames.items():
        if df.isEmpty():
            raise ValueError(f"{name}: source is empty - refusing to sync (would delete everything)")
        target = table(cfg, name)
        spark.sql(DDL[name].format(table=target))
        on = " AND ".join(f"t.{k} = s.{k}" for k in GRAIN[name])
        out[target] = spark.sql(MERGE_SQL.format(target=target, on=on), source=df).first().asDict()
    return out


def checks(cfg: Config) -> dict:
    cty, cat, haz, sdg = (table(cfg, n) for n in GRAIN)
    return {
        "country_ref": [
            Check("grain_unique", "SELECT count(*) - count(DISTINCT country_key) FROM {t}"),
            Check("38_countries", "SELECT abs(count(*) - 38) FROM {t}"),
            Check("eu27_count", "SELECT abs(count_if(is_eu27) - 27) FROM {t}"),
            Check("eiopa_names_all_mapped",                       # every EIOPA country finds its key
                  f"SELECT count(DISTINCT reporting_country) FROM {cfg.catalog}.silver.eiopa_sq_observation "
                  f"WHERE NOT is_aggregate AND reporting_country NOT IN (SELECT eiopa_name FROM {{t}})"),
        ],
        "catdat_country_year": [
            Check("grain_unique", "SELECT count(*) - count(DISTINCT country_key, year) FROM {t}"),
            Check("one_row_per_country_year", "SELECT abs(count(*) - 38 * 45) FROM {t}", 0, "warn"),
            Check("countries_in_ref", f"SELECT count(*) FROM {{t}} WHERE country_key NOT IN "
                                      f"(SELECT country_key FROM {cty})"),
            Check("c12_blank_means_zero_proof",                   # blank CATDAT total vs SDG: must be 0 every time
                  f"SELECT count(*) FROM {{t}} c JOIN {sdg} s ON s.geo = c.country_key AND s.year = c.year "
                  f"AND s.loss_type = 'LOSS' WHERE c.total_loss_blank AND s.value_meur IS NOT NULL "
                  f"AND s.value_meur <> 0"),
            Check("losses_non_negative", "SELECT count(*) FROM {t} WHERE total_loss_meur < 0 OR insured_loss_meur < 0"),
        ],
        "catdat_country_hazard": [
            Check("grain_unique", "SELECT count(*) - count(DISTINCT country_key, hazard_key) FROM {t}"),
            Check("38_x_4_rows", "SELECT abs(count(*) - 152) FROM {t}"),
            Check("hazards_add_up_to_years",                      # Doc 1 test: max difference 0.0 m EUR
                  f"SELECT coalesce(max(abs(h.s - y.s)), 0) FROM "
                  f"(SELECT country_key, sum(total_loss_meur) s FROM {{t}} GROUP BY 1) h JOIN "
                  f"(SELECT country_key, sum(total_loss_meur) s FROM {cat} GROUP BY 1) y USING (country_key)", 0.01),
        ],
        "sdg_climate_loss": [
            Check("grain_unique", "SELECT count(*) - count(DISTINCT loss_type, geo, year) FROM {t}"),
            Check("year_parsed", "SELECT count(*) FROM {t} WHERE year IS NULL"),
            Check("four_loss_types", "SELECT abs(count(DISTINCT loss_type) - 4) FROM {t}"),
        ],
    }


def run(spark: SparkSession, cfg: Config) -> dict:
    counts = merge(spark, cfg, build(spark, cfg))
    for name, chk in checks(cfg).items():
        run_checks(spark, cfg, table(cfg, name), chk)
    return counts