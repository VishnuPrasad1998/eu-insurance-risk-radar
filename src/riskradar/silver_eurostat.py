"""Silver for Eurostat JSON-stat datasets (Doc 1 rule C14): one row per observation, MERGE on the grain."""
import json
from datetime import datetime

import pandas as pd
from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from riskradar.config import Config
from riskradar.dq import Check, run_checks
from riskradar.jsonstat import decode, header

BRONZE_TABLES = ("eurostat_gdp", "eurostat_population", "eurostat_gdp_deflator")

DDL = """
CREATE TABLE IF NOT EXISTS {table} (
  dataset         STRING NOT NULL COMMENT 'Bronze table = Eurostat dataset (eurostat_gdp, ...)',
  dim_key         STRING NOT NULL COMMENT 'All dimension codes, e.g. freq=A|unit=CP_MEUR|na_item=B1GQ|geo=DE|time=2024',
  dims            MAP<STRING, STRING> COMMENT 'Same codes as a map, for flexible filtering',
  geo             STRING COMMENT 'Eurostat geo code (DE, FR, EU27_2020 ...)',
  geo_label       STRING,
  time_period     STRING COMMENT 'Period as published (2024)',
  year            INT,
  unit            STRING COMMENT 'CP_MEUR = current prices, million euro; NR = number; ...',
  na_item         STRING COMMENT 'National-accounts item (B1GQ = GDP); NULL for datasets without it',
  value           DOUBLE,
  obs_status      STRING COMMENT 'Eurostat flag: p = provisional, e = estimated, b = break in series',
  flat_index      INT    COMMENT 'Position in the JSON-stat value array (for tracing back to bronze)',
  dataset_label   STRING,
  dataset_updated TIMESTAMP COMMENT 'Eurostat "updated" time of the delivered dataset',
  _source_file    STRING,
  _ingest_date    DATE,
  _row_hash       STRING COMMENT 'sha256 of value + obs_status; MERGE updates only when it changes',
  _loaded_at      TIMESTAMP
)
CLUSTER BY AUTO
TBLPROPERTIES (delta.enableChangeDataFeed = true)
"""

ROW_COLS = ["dataset", "dim_key", "dims_json", "geo", "geo_label", "time_period", "year", "unit", "na_item",
            "value", "obs_status", "flat_index", "dataset_label", "dataset_updated", "_source_file", "_ingest_date"]
ROW_SCHEMA = ("dataset STRING, dim_key STRING, dims_json STRING, geo STRING, geo_label STRING, time_period STRING, "
              "year INT, unit STRING, na_item STRING, value DOUBLE, obs_status STRING, flat_index INT, "
              "dataset_label STRING, dataset_updated TIMESTAMP, _source_file STRING, _ingest_date DATE")


def silver_table(cfg: Config) -> str:
    return f"{cfg.catalog}.silver.eurostat_observation"


def latest_delivery(spark: SparkSession, cfg: Config, name: str):
    """Each delivery is the full dataset, so the newest bronze row is all we need."""
    w = Window.orderBy(F.col("_ingest_date").desc(), F.col("_ingested_at").desc())
    return (spark.table(f"{cfg.catalog}.bronze.{name}")
                 .withColumn("_rn", F.row_number().over(w)).where("_rn = 1")
                 .select("json_text", "_source_file", "_ingest_date").first())


def decode_rows(dataset: str, text: str, source_file: str, ingest_date) -> list[tuple]:
    """One tuple per observation (pure Python, testable without Spark)."""
    h = header(text)
    updated = datetime.strptime(h["updated"], "%Y-%m-%dT%H:%M:%S%z") if h["updated"] else None
    rows = []
    for i, dims, v, status in decode(text):
        t = dims.get("time")
        rows.append((dataset, "|".join(f"{k}={c}" for k, c in dims.items()), json.dumps(dims),
                     dims.get("geo"), h["geo_labels"].get(dims.get("geo")), t, int(t) if t and t.isdigit() else None,
                     dims.get("unit"), dims.get("na_item"), float(v), status, i,
                     h["label"], updated, source_file, ingest_date))
    return rows


def build(spark: SparkSession, cfg: Config) -> DataFrame:
    """Silver-ready rows from the newest delivery of every Eurostat bronze table (nothing is written)."""
    rows = []
    for name in BRONZE_TABLES:
        b = latest_delivery(spark, cfg, name)
        rows += decode_rows(name, b.json_text, b._source_file, b._ingest_date)
    df = spark.createDataFrame(pd.DataFrame(rows, columns=ROW_COLS), ROW_SCHEMA)
    return (df.withColumn("dims", F.from_json("dims_json", "map<string,string>"))
              .withColumn("_row_hash", F.sha2(F.to_json(F.struct("value", "obs_status")), 256))
              .withColumn("_loaded_at", F.current_timestamp())
              .select("dataset", "dim_key", "dims", "geo", "geo_label", "time_period", "year", "unit", "na_item",
                      "value", "obs_status", "flat_index", "dataset_label", "dataset_updated",
                      "_source_file", "_ingest_date", "_row_hash", "_loaded_at"))


MERGE_SQL = """
MERGE INTO {target} AS t
USING {{source}} AS s
ON t.dataset = s.dataset AND t.dim_key = s.dim_key
WHEN MATCHED AND t._row_hash <> s._row_hash THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE AND t.dataset IN ({datasets}) THEN DELETE
"""


def merge(spark: SparkSession, cfg: Config, df: DataFrame) -> dict:
    """Full-snapshot sync: insert new, update changed, delete what Eurostat no longer publishes."""
    target = silver_table(cfg)
    spark.sql(DDL.format(table=target))
    datasets = ", ".join(f"'{d}'" for d in BRONZE_TABLES)
    result = spark.sql(MERGE_SQL.format(target=target, datasets=datasets), source=df)
    return result.first().asDict()


def checks() -> list[Check]:
    return [
        Check("grain_unique", "SELECT count(*) - count(DISTINCT dataset, dim_key) FROM {t}"),
        Check("all_datasets_present", f"SELECT {len(BRONZE_TABLES)} - count(DISTINCT dataset) FROM {{t}}"),
        Check("value_not_null", "SELECT count(*) FROM {t} WHERE value IS NULL"),
        Check("year_parsed", "SELECT count(*) FROM {t} WHERE year IS NULL"),
        Check("decoder_test_de_pop_2024",                    # Doc 1 C14 test value; warn because Eurostat may revise
              "SELECT coalesce(max(abs(value - 83456045)), 1) FROM {t} "
              "WHERE dataset = 'eurostat_population' AND geo = 'DE' AND time_period = '2024'", 0, "warn"),
        Check("dataset_age_days",
              "SELECT datediff(current_date(), min(dataset_updated)) FROM {t}", 120, "warn"),
    ]


def run(spark: SparkSession, cfg: Config) -> dict:
    counts = merge(spark, cfg, build(spark, cfg))
    run_checks(spark, cfg, silver_table(cfg), checks())
    return counts