"""Lakeflow port of the ECB slice: the same bronze -> silver -> gold logic as notebooks 10 / 20, written as a
Lakeflow Spark Declarative Pipeline (target schema risk_radar.lakeflow, so nothing of the notebook pipeline changes).

  bronze_ecb_yield_10y, bronze_ecb_hicp   streaming tables   Auto Loader on landing/raw/ecb, everything STRING
  ecb_typed                               temporary view     riskradar.silver_ecb.to_silver (shared code) + expectations
  ecb_observation                         streaming table    AUTO CDC, SCD type 1: newest delivery per series x period
  ecb_observation_history                 streaming table    AUTO CDC, SCD type 2: every revision of value / status
  ecb_month                               materialized view  HICP + month-end AAA 10y (continuous and annual, rule C15)

The notebook pipeline needs a window (row_number per period) plus a MERGE to keep the newest delivery; here one
AUTO CDC flow sequenced by _ingest_date does the same, and it also handles deliveries that arrive out of order.
"""
import os
import sys

from pyspark import pipelines as dp
from pyspark.sql import SparkSession, Window, functions as F

spark = SparkSession.getActiveSession()
ECB_PATH = spark.conf.get("rr.ecb_path")                       # /Volumes/<catalog>/landing/raw/ecb/

# Reuse the tested transformation from the repo instead of copying it (one definition of "silver ECB").
_src = spark.conf.get("rr.src_path")
for _p in (_src, "/Workspace" + _src):
    if os.path.isdir(os.path.join(_p, "riskradar")):
        sys.path.insert(0, _p)
        break
else:
    raise ImportError(f"riskradar package not found under {_src} - check rr.src_path in resources/lakeflow_ecb.yml")
from riskradar.silver_ecb import to_silver                    # noqa: E402

SOURCES = {"ecb_yield_10y": "ecb_yield_10y_aaa.csv", "ecb_hicp": "ecb_hicp.csv"}   # same files as bronze.CSV_SOURCES


def bronze_table(name: str, file_glob: str):
    """One streaming table per CSV, like notebook 10: column names lower-cased, values kept as STRING."""
    @dp.table(name=f"bronze_{name}", comment=f"ECB {name} exactly as delivered (STRING) + lineage columns")
    @dp.expect_or_fail("ingest_date_in_path", "_ingest_date IS NOT NULL")
    def _bronze():
        raw = (spark.readStream.format("cloudFiles")
               .option("cloudFiles.format", "csv")
               .option("cloudFiles.inferColumnTypes", "false")
               .option("header", "true")
               .option("pathGlobFilter", file_glob)
               .load(ECB_PATH))
        data = [c for c in raw.columns if c not in ("_rescued_data", "ingest_date")]
        return (raw.select(*[F.col(f"`{c}`").alias(c.lower()) for c in data], "_rescued_data")
                   .withColumn("_source_file", F.col("_metadata.file_path"))
                   .withColumn("_ingested_at", F.current_timestamp())
                   .withColumn("_ingest_date", F.to_date(F.regexp_extract(
                       F.col("_metadata.file_path"), r"ingest_date=(\d{4}-\d{2}-\d{2})", 1))))


for _name, _glob in SOURCES.items():
    bronze_table(_name, _glob)


@dp.temporary_view(name="ecb_typed")
@dp.expect_all_or_drop({"obs_date_parsed": "obs_date IS NOT NULL",          # same rules as silver_ecb.checks()
                        "value_parsed": "value IS NOT NULL",
                        "key_present": "series_key IS NOT NULL AND time_period IS NOT NULL"})
@dp.expect("yield_compounding_set", "source_table <> 'ecb_yield_10y' OR compounding = 'continuous'")
def ecb_typed():
    parts = [to_silver(spark.readStream.table(f"bronze_{n}").withColumn("source_table", F.lit(n)))
             for n in SOURCES]
    return parts[0].unionByName(parts[1])


dp.create_streaming_table(name="ecb_observation",
                          comment="ECB series, one row per series x period, newest delivery wins (SCD type 1)")
dp.create_auto_cdc_flow(target="ecb_observation", source="ecb_typed",
                        keys=["series_key", "time_period"], sequence_by="_ingest_date",
                        stored_as_scd_type=1)

dp.create_streaming_table(name="ecb_observation_history",
                          comment="Every revision of an ECB value or status across deliveries (SCD type 2)")
dp.create_auto_cdc_flow(target="ecb_observation_history", source="ecb_typed",
                        keys=["series_key", "time_period"], sequence_by="_ingest_date",
                        stored_as_scd_type=2, track_history_column_list=["value", "obs_status"])


@dp.materialized_view(name="ecb_month",
                      comment="Per month: HICP annual rate and the AAA 10y yield on the last business day "
                              "(continuous as published, and converted to annual compounding: exp(r) - 1)")
def ecb_month():
    s = spark.read.table("ecb_observation")
    hicp = (s.where("source_table = 'ecb_hicp'")
             .select(F.col("obs_date").alias("month_end"), F.col("value").alias("hicp_annual_rate_pct")))
    last = Window.partitionBy("month_end").orderBy(F.col("obs_date").desc())
    aaa = (s.where("source_table = 'ecb_yield_10y'")
            .withColumn("month_end", F.last_day("obs_date"))
            .withColumn("_rn", F.row_number().over(last)).where("_rn = 1")
            .select("month_end", F.col("obs_date").alias("aaa_obs_date"),
                    F.col("value").alias("aaa_10y_cont_pct")))
    return (hicp.join(aaa, "month_end", "full")
                .withColumn("aaa_10y_annual_pct", F.round((F.exp(F.col("aaa_10y_cont_pct") / 100) - 1) * 100, 4)))