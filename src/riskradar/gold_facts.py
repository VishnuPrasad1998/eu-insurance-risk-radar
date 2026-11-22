"""Gold facts, part 1 (Doc 1 section 6): EIOPA, market and macro facts.

  fact_solvency       country x quarter x undertaking type   own funds, SCR/MCR, tiers, published ratios + percentiles
  fact_balance_sheet  country x quarter x undertaking type x item   S.02.01 values (C5: never-populated items dropped)
  fact_underwriting   country x quarter x item               S.05.01 year-to-date + single-quarter values (C7)
  fact_market_series  series x observation date              ECB AAA 10y yield and HICP
  fact_rfr_curve      curve x month-end x curve type x maturity   EIOPA spot rates + volatility adjustment
  fact_macro          country x year                         GDP, population, GDP deflator
EIOPA's EEA aggregate is kept out of every fact (C6): it is a check value, never a row to add up.
"""
from pyspark.sql import DataFrame, SparkSession, functions as F

from riskradar.config import Config
from riskradar.dq import Check, run_checks
from riskradar.gold_common import gold, sync

# S.23.01 item code -> fact_solvency column (amounts in million EUR, ratios as published)
SOLVENCY_ITEMS = {
    "R0500": "available_own_funds_scr_meur", "R0510": "available_own_funds_mcr_meur",
    "R0540": "eligible_own_funds_scr_meur", "R0550": "eligible_own_funds_mcr_meur",
    "R0580": "scr_meur", "R0600": "mcr_meur",
    "R0540 - C0020": "eof_tier1_unrestricted_meur", "R0540 - C0030": "eof_tier1_restricted_meur",
    "R0540 - C0040": "eof_tier2_meur", "R0540 - C0050": "eof_tier3_meur",
    "R0620": "scr_ratio_published", "R0620_P10": "scr_ratio_p10", "R0620_P25": "scr_ratio_p25",
    "R0620_P50": "scr_ratio_p50", "R0620_P75": "scr_ratio_p75", "R0620_P90": "scr_ratio_p90",
    "R0640": "mcr_ratio_published", "R0640_P10": "mcr_ratio_p10", "R0640_P25": "mcr_ratio_p25",
    "R0640_P50": "mcr_ratio_p50", "R0640_P75": "mcr_ratio_p75", "R0640_P90": "mcr_ratio_p90",
}


def _fk(cat: str, col: str, dim: str, dim_col: str | None = None) -> str:
    return f"CONSTRAINT {{name}}_{col}_fk FOREIGN KEY ({col}) REFERENCES {cat}.gold.{dim} ({dim_col or col})"


def ddl(cfg: Config) -> dict:
    """DDL per fact, with a composite PRIMARY KEY and FOREIGN KEYs to the dimensions (informational in UC)."""
    c = cfg.catalog
    amounts = ",\n  ".join(f"{col} {'DOUBLE' if 'ratio' in col else 'DECIMAL(20,6)'}" for col in SOLVENCY_ITEMS.values())
    d = {
        "fact_solvency": f"""
CREATE TABLE IF NOT EXISTS {{table}} (
  country_key STRING NOT NULL, date_key INT NOT NULL, undertaking_type_key STRING NOT NULL,
  {amounts},
  n_submissions INT COMMENT 'Undertakings reporting (max over the items of the row)',
  _row_hash STRING, _loaded_at TIMESTAMP,
  CONSTRAINT fact_solvency_pk PRIMARY KEY (country_key, date_key, undertaking_type_key),
  {_fk(c, 'country_key', 'dim_country')}, {_fk(c, 'date_key', 'dim_date')},
  {_fk(c, 'undertaking_type_key', 'dim_undertaking_type')}
) CLUSTER BY AUTO COMMENT 'EIOPA S.23.01 own funds and solvency, one row per country x quarter x undertaking type'""",
        "fact_balance_sheet": f"""
CREATE TABLE IF NOT EXISTS {{table}} (
  country_key STRING NOT NULL, date_key INT NOT NULL, undertaking_type_key STRING NOT NULL, item_key STRING NOT NULL,
  value_meur DECIMAL(20,6) COMMENT 'NULL = not published (never filled with 0, C5)', n_submissions INT,
  _row_hash STRING, _loaded_at TIMESTAMP,
  CONSTRAINT fact_balance_sheet_pk PRIMARY KEY (country_key, date_key, undertaking_type_key, item_key),
  {_fk(c, 'country_key', 'dim_country')}, {_fk(c, 'date_key', 'dim_date')},
  {_fk(c, 'undertaking_type_key', 'dim_undertaking_type')}, {_fk(c, 'item_key', 'dim_item')}
) CLUSTER BY AUTO COMMENT 'EIOPA S.02.01 balance sheet'""",
        "fact_underwriting": f"""
CREATE TABLE IF NOT EXISTS {{table}} (
  country_key STRING NOT NULL, date_key INT NOT NULL, item_key STRING NOT NULL,
  value_ytd_meur DECIMAL(20,6) COMMENT 'As published: year-to-date (not additive across quarters)',
  value_quarter_meur DECIMAL(20,6) COMMENT 'Single quarter (C7); additive across quarters',
  n_submissions INT, _row_hash STRING, _loaded_at TIMESTAMP,
  CONSTRAINT fact_underwriting_pk PRIMARY KEY (country_key, date_key, item_key),
  {_fk(c, 'country_key', 'dim_country')}, {_fk(c, 'date_key', 'dim_date')}, {_fk(c, 'item_key', 'dim_item')}
) CLUSTER BY AUTO COMMENT 'EIOPA S.05.01 premiums, claims, expenses (ratios excluded: see silver for Z0001/Z0002)'""",
        "fact_market_series": f"""
CREATE TABLE IF NOT EXISTS {{table}} (
  series_key STRING NOT NULL, date_key INT NOT NULL, value DOUBLE, obs_status STRING,
  _row_hash STRING, _loaded_at TIMESTAMP,
  CONSTRAINT fact_market_series_pk PRIMARY KEY (series_key, date_key),
  {_fk(c, 'series_key', 'dim_series')}, {_fk(c, 'date_key', 'dim_date')}
) CLUSTER BY AUTO COMMENT 'ECB series: AAA 10y spot (daily), HICP annual rate (monthly, month-end date)'""",
        "fact_rfr_curve": f"""
CREATE TABLE IF NOT EXISTS {{table}} (
  country_key STRING NOT NULL COMMENT 'EA for the euro curve', date_key INT NOT NULL COMMENT 'Reference month-end',
  curve_type STRING NOT NULL, maturity_years INT NOT NULL,
  spot_rate DOUBLE COMMENT 'Decimal (0.03138 = 3.138 %)', va_bp DOUBLE COMMENT 'Volatility adjustment in bp (with-VA curves only)',
  _row_hash STRING, _loaded_at TIMESTAMP,
  CONSTRAINT fact_rfr_curve_pk PRIMARY KEY (country_key, date_key, curve_type, maturity_years),
  {_fk(c, 'country_key', 'dim_country')}, {_fk(c, 'date_key', 'dim_date')}
) CLUSTER BY AUTO COMMENT 'EIOPA risk-free rate term structures'""",
        "fact_macro": f"""
CREATE TABLE IF NOT EXISTS {{table}} (
  country_key STRING NOT NULL, date_key INT NOT NULL COMMENT 'Year-end of the reference year',
  gdp_meur DECIMAL(20,6) COMMENT 'B1GQ, current prices, million EUR', gdp_status STRING COMMENT 'Eurostat flag, p = provisional',
  population BIGINT COMMENT 'Population on 1 January', gdp_deflator DOUBLE, gdp_deflator_unit STRING,
  _row_hash STRING, _loaded_at TIMESTAMP,
  CONSTRAINT fact_macro_pk PRIMARY KEY (country_key, date_key),
  {_fk(c, 'country_key', 'dim_country')}, {_fk(c, 'date_key', 'dim_date')}
) COMMENT 'Eurostat GDP, population and GDP deflator per country (incl. EA = euro area) and year'""",
    }
    return {name: sql.replace("{name}", name) for name, sql in d.items()}


KEYS = {"fact_solvency": ["country_key", "date_key", "undertaking_type_key"],
        "fact_balance_sheet": ["country_key", "date_key", "undertaking_type_key", "item_key"],
        "fact_underwriting": ["country_key", "date_key", "item_key"],
        "fact_market_series": ["series_key", "date_key"],
        "fact_rfr_curve": ["country_key", "date_key", "curve_type", "maturity_years"],
        "fact_macro": ["country_key", "date_key"]}


def _date_key(col: str):
    return F.date_format(F.col(col), "yyyyMMdd").cast("int")


def eiopa(spark: SparkSession, cfg: Config, template: str) -> DataFrame:
    """Silver EIOPA rows of one template with the conformed keys; the EEA aggregate is dropped (C6)."""
    c = cfg.catalog
    country = spark.table(gold(cfg, "dim_country")).select("country_key", F.col("eiopa_name").alias("reporting_country"))
    utype = spark.table(gold(cfg, "dim_undertaking_type")).select("undertaking_type_key",
                                                                  F.col("undertaking_type").alias("segment"))
    item = spark.table(gold(cfg, "dim_item")).select("item_key", "has_data")
    df = (spark.table(f"{c}.silver.eiopa_sq_observation").where((F.col("template") == template) & ~F.col("is_aggregate"))
               .join(country, "reporting_country", "left")
               .join(item, "item_key", "left")
               .withColumn("date_key", _date_key("quarter_end")))
    if template != "S.05.01":
        df = df.join(utype, "segment", "left")
    return df


def build_solvency(spark: SparkSession, cfg: Config) -> DataFrame:
    df = eiopa(spark, cfg, "S.23.01")
    cols = [F.max(F.when(F.col("item_code") == code,
                         F.col("value").cast("double") if "ratio" in name else F.col("value"))).alias(name)
            for code, name in SOLVENCY_ITEMS.items()]
    return (df.groupBy("country_key", "date_key", "undertaking_type_key")
              .agg(*cols, F.max("n_submissions").alias("n_submissions")))


def build_balance_sheet(spark: SparkSession, cfg: Config) -> DataFrame:
    return (eiopa(spark, cfg, "S.02.01").where("has_data")                                    # C5
              .select("country_key", "date_key", "undertaking_type_key", "item_key",
                      F.col("value").alias("value_meur"), "n_submissions"))


def build_underwriting(spark: SparkSession, cfg: Config) -> DataFrame:
    return (eiopa(spark, cfg, "S.05.01").where("has_data AND NOT is_ratio")                 # C5, C8
              .select("country_key", "date_key", "item_key", F.col("value").alias("value_ytd_meur"),
                      F.col("value_quarter").alias("value_quarter_meur"), "n_submissions"))


def build_market_series(spark: SparkSession, cfg: Config) -> DataFrame:
    return (spark.table(f"{cfg.catalog}.silver.ecb_observation")
                 .select("series_key", _date_key("obs_date").alias("date_key"), "value", "obs_status"))


def build_rfr_curve(spark: SparkSession, cfg: Config) -> DataFrame:
    c = cfg.catalog
    country = spark.table(gold(cfg, "dim_country")).select("country_key", "rfr_column").where("rfr_column IS NOT NULL")
    va = spark.table(f"{c}.silver.rfr_curve_param").select("reference_date", "curve_type", "rfr_column",
                                                            F.col("va").alias("va_bp"))
    return (spark.table(f"{c}.silver.rfr_curve")
                 .join(va, ["reference_date", "curve_type", "rfr_column"], "left")
                 .join(country, "rfr_column", "left")
                 .select("country_key", _date_key("reference_date").alias("date_key"), "curve_type",
                         "maturity_years", "spot_rate", "va_bp"))


def build_macro(spark: SparkSession, cfg: Config) -> DataFrame:
    c = cfg.catalog
    geo = (spark.table(gold(cfg, "dim_country")).where("geo_type IN ('eea_country', 'currency_area')")
                .select("country_key", F.col("eurostat_geo").alias("geo")))
    obs = spark.table(f"{c}.silver.eurostat_observation").join(geo, "geo")
    gdp = (obs.where("dataset = 'eurostat_gdp' AND na_item = 'B1GQ' AND unit = 'CP_MEUR'")
              .select("country_key", "year", F.col("value").cast("decimal(20,6)").alias("gdp_meur"),
                      F.col("obs_status").alias("gdp_status")))
    pop = (obs.where("dataset = 'eurostat_population'")
              .select("country_key", "year", F.col("value").cast("bigint").alias("population")))
    defl = (obs.where("dataset = 'eurostat_gdp_deflator'")
               .select("country_key", "year", F.col("value").alias("gdp_deflator"),
                       F.col("unit").alias("gdp_deflator_unit")))
    return (gdp.join(pop, ["country_key", "year"], "full").join(defl, ["country_key", "year"], "full")
               .select("country_key", (F.col("year") * 10000 + 1231).alias("date_key"),
                       "gdp_meur", "gdp_status", "population", "gdp_deflator", "gdp_deflator_unit"))


BUILDERS = {"fact_solvency": build_solvency, "fact_balance_sheet": build_balance_sheet,
            "fact_underwriting": build_underwriting, "fact_market_series": build_market_series,
            "fact_rfr_curve": build_rfr_curve, "fact_macro": build_macro}


def build(spark: SparkSession, cfg: Config) -> dict:
    return {name: fn(spark, cfg) for name, fn in BUILDERS.items()}


def merge(spark: SparkSession, cfg: Config, frames: dict) -> dict:
    d = ddl(cfg)
    return {gold(cfg, n): sync(spark, df, gold(cfg, n), KEYS[n], d[n]) for n, df in frames.items()}


# --------------------------------------------------------------------------- checks
FKS = {  # fact column -> (dimension, dimension column)
    "country_key": ("dim_country", "country_key"), "date_key": ("dim_date", "date_key"),
    "undertaking_type_key": ("dim_undertaking_type", "undertaking_type_key"),
    "item_key": ("dim_item", "item_key"), "series_key": ("dim_series", "series_key"),
}


def fk_checks(cfg: Config, name: str) -> list[Check]:
    """No orphan keys: every key value must exist in its dimension (also catches unmapped = NULL keys)."""
    out = []
    for col in KEYS[name]:
        if col in FKS:
            dim, dcol = FKS[col]
            out.append(Check(f"fk_{col}", f"SELECT count(*) FROM {{t}} f LEFT ANTI JOIN {gold(cfg, dim)} d "
                                          f"ON f.{col} = d.{dcol}"))
    return out


def checks(cfg: Config) -> dict:
    def pk(name):
        k = ", ".join(KEYS[name])
        return Check("pk_unique", f"SELECT count(*) - count(DISTINCT {k}) FROM {{t}}")
    out = {n: [pk(n), *fk_checks(cfg, n)] for n in KEYS}
    out["fact_solvency"] += [
        Check("rows_4187", "SELECT abs(count(*) - 4187) FROM {t}", 0, "warn"),
        Check("doc1_de_2026q2_scr_ratio", "SELECT coalesce(abs(max(scr_ratio_published) - 3.03872), 1) FROM {t} "
              "WHERE country_key = 'DE' AND date_key = 20260630 AND undertaking_type_key = 'all'", 0.000001, "warn"),
        Check("tiers_add_up_to_eligible", "SELECT count(*) FROM {t} WHERE eof_tier1_unrestricted_meur IS NOT NULL "
              "AND abs(coalesce(eof_tier1_unrestricted_meur,0) + coalesce(eof_tier1_restricted_meur,0) "
              "+ coalesce(eof_tier2_meur,0) + coalesce(eof_tier3_meur,0) - eligible_own_funds_scr_meur) "
              "> 0.01 * eligible_own_funds_scr_meur", 0, "warn"),
    ]
    out["fact_balance_sheet"] += [Check("no_never_populated_items", f"SELECT count(*) FROM {{t}} f JOIN "
                                        f"{gold(cfg, 'dim_item')} i USING (item_key) WHERE NOT i.has_data")]
    out["fact_underwriting"] += [
        Check("doc1_de_gwp_2025q2", "SELECT coalesce(abs(max(value_quarter_meur) - 21275.806267), 1) FROM {t} "
              "WHERE country_key = 'DE' AND date_key = 20250630 AND item_key = 'S.05.01|R0110'", 0.001, "warn"),
        Check("no_ratio_rows", "SELECT count(*) FROM {t} WHERE item_key RLIKE '\\\\|Z'"),
    ]
    out["fact_rfr_curve"] += [Check("rows_per_month_12300", "SELECT count(*) FROM (SELECT date_key FROM {t} "
                                    "GROUP BY date_key HAVING count(*) <> 12300)", 0, "warn")]
    out["fact_macro"] += [Check("doc1_de_pop_2024", "SELECT coalesce(abs(max(population) - 83456045), 1) FROM {t} "
                                "WHERE country_key = 'DE' AND date_key = 20241231", 0, "warn")]
    return out


def run(spark: SparkSession, cfg: Config) -> dict:
    counts = merge(spark, cfg, build(spark, cfg))
    for name, chk in checks(cfg).items():
        run_checks(spark, cfg, gold(cfg, name), chk)
    return counts