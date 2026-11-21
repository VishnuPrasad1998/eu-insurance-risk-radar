"""Silver for ECB series (Doc 1 rule C15): one typed row per series x period, MERGE on that grain."""
from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from riskradar.config import Config
from riskradar.dq import Check, run_checks

BRONZE_TABLES = ("ecb_yield_10y", "ecb_hicp")

DDL = """
CREATE TABLE IF NOT EXISTS {table} (
  series_key   STRING NOT NULL COMMENT 'ECB series key (KEY column)',
  time_period  STRING NOT NULL COMMENT 'Period exactly as published: 2026-11-20 (daily) or 2026-10 (monthly)',
  obs_date     DATE   COMMENT 'Daily series: the day. Monthly series: the month-end',
  frequency    STRING COMMENT 'B = business day, M = monthly',
  ref_area     STRING COMMENT 'U2 = euro area (changing composition)',
  value        DOUBLE COMMENT 'OBS_VALUE in the unit given by unit / unit_mult',
  obs_status   STRING COMMENT 'ECB observation status: A = normal, E = estimated, P = provisional',
  unit         STRING COMMENT 'PCPA = percent per annum, PCCH = percentage change',
  unit_mult    INT    COMMENT 'Power of ten multiplier (0 = none)',
  title        STRING,
  title_compl  STRING,
  compounding  STRING COMMENT 'continuous for the AAA spot rate (rule C15); NULL where not applicable',
  source_table STRING COMMENT 'Bronze table the row came from',
  _source_file STRING,
  _ingest_date DATE   COMMENT 'Landing date of the delivery this row came from',
  _row_hash    STRING COMMENT 'sha256 of the business columns; MERGE updates only when it changes',
  _loaded_at   TIMESTAMP
)
CLUSTER BY AUTO
TBLPROPERTIES (delta.enableChangeDataFeed = true)
"""


def silver_table(cfg: Config) -> str:
    return f"{cfg.catalog}.silver.ecb_observation"


def read_bronze(spark: SparkSession, cfg: Config, name: str) -> DataFrame:
    """All deliveries of one bronze table, with the table name attached."""
    return spark.table(f"{cfg.catalog}.bronze.{name}").withColumn("source_table", F.lit(name))


def latest_per_grain(df: DataFrame) -> DataFrame:
    """Bronze is append-only (one full history per delivery): keep the newest delivery of each period."""
    w = Window.partitionBy("key", "time_period").orderBy(F.col("_ingest_date").desc(), F.col("_ingested_at").desc())
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def to_silver(df: DataFrame) -> DataFrame:
    """Rename, type and enrich. try_* functions return NULL instead of failing; DQ checks catch the NULLs."""
    tp = F.col("time_period")
    obs_date = (F.when(F.col("freq") == "M",
                       F.last_day(F.try_to_timestamp(F.concat(tp, F.lit("-01")), F.lit("yyyy-MM-dd"))))
                 .otherwise(F.try_to_timestamp(tp, F.lit("yyyy-MM-dd")).cast("date")))
    out = df.select(
        F.trim("key").alias("series_key"),
        F.trim(tp).alias("time_period"),
        obs_date.alias("obs_date"),
        F.col("freq").alias("frequency"),
        F.col("ref_area"),
        F.col("obs_value").try_cast("double").alias("value"),
        F.col("obs_status"),
        F.col("unit"),
        F.col("unit_mult").try_cast("int").alias("unit_mult"),
        F.col("title"),
        F.col("title_compl"),
        F.when(F.lower("title_compl").contains("continuous compounding"), F.lit("continuous")).alias("compounding"),
        F.col("source_table"),
        F.col("_source_file"),
        F.col("_ingest_date"),
    )
    business = ["value", "obs_status", "unit", "unit_mult", "title", "title_compl", "obs_date"]
    return (out.withColumn("_row_hash", F.sha2(F.to_json(F.struct(*business)), 256))
               .withColumn("_loaded_at", F.current_timestamp()))


def build(spark: SparkSession, cfg: Config) -> DataFrame:
    """Silver-ready rows from every ECB bronze table (nothing is written)."""
    parts = [to_silver(latest_per_grain(read_bronze(spark, cfg, n))) for n in BRONZE_TABLES]
    df = parts[0]
    for p in parts[1:]:
        df = df.unionByName(p)
    return df


MERGE_SQL = """
MERGE INTO {target} AS t
USING {source} AS s
ON t.series_key = s.series_key AND t.time_period = s.time_period
WHEN MATCHED AND t._row_hash <> s._row_hash THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
"""


def merge(spark: SparkSession, cfg: Config, df: DataFrame) -> dict:
    """Create the table if needed, MERGE, return Delta's row counts."""
    target = silver_table(cfg)
    spark.sql(DDL.format(table=target))
    result = spark.sql(MERGE_SQL.format(target=target, source="{source}"), source=df)
    return result.first().asDict()


def checks() -> list[Check]:
    return [
        Check("grain_unique", "SELECT count(*) - count(DISTINCT series_key, time_period) FROM {t}"),
        Check("obs_date_parsed", "SELECT count(*) FROM {t} WHERE obs_date IS NULL"),
        Check("value_parsed", "SELECT count(*) FROM {t} WHERE value IS NULL"),
        Check("yield_compounding_set",
              "SELECT count(*) FROM {t} WHERE source_table = 'ecb_yield_10y' AND compounding IS NULL"),
        Check("yield_freshness_days",
              "SELECT datediff(current_date(), max(obs_date)) FROM {t} WHERE frequency = 'B'", 7, "warn"),
        Check("hicp_freshness_days",
              "SELECT datediff(current_date(), max(obs_date)) FROM {t} WHERE frequency = 'M'", 75, "warn"),
    ]


def run(spark: SparkSession, cfg: Config) -> dict:
    """Build, MERGE, check. Returns the MERGE counts."""
    counts = merge(spark, cfg, build(spark, cfg))
    run_checks(spark, cfg, silver_table(cfg), checks())
    return counts