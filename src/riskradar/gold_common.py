"""Shared gold helpers: one full-snapshot MERGE for every dimension and fact table."""
from pyspark.sql import DataFrame, SparkSession, functions as F

from riskradar.config import Config

SYNC_SQL = """
MERGE INTO {target} AS t
USING {{source}} AS s
ON {on}
WHEN MATCHED AND t._row_hash <> s._row_hash THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE THEN DELETE
"""


def gold(cfg: Config, name: str) -> str:
    return f"{cfg.catalog}.gold.{name}"


def with_hash(df: DataFrame, keys: list[str]) -> DataFrame:
    """_row_hash over every non-key column, _loaded_at last: MERGE rewrites a row only when it really changed."""
    attrs = [c for c in df.columns if c not in keys]
    return (df.withColumn("_row_hash", F.sha2(F.to_json(F.struct(*attrs)), 256))
              .withColumn("_loaded_at", F.current_timestamp()))


def sync(spark: SparkSession, df: DataFrame, target: str, keys: list[str], ddl: str) -> dict:
    """Create the table if needed, then insert new / update changed / delete vanished rows. Empty source aborts."""
    if df.isEmpty():
        raise ValueError(f"{target}: source is empty - refusing to sync (would delete everything)")
    spark.sql(ddl.format(table=target))
    on = " AND ".join(f"t.{k} <=> s.{k}" for k in keys)          # <=> : NULL-safe equality
    src = with_hash(df, keys)
    return spark.sql(SYNC_SQL.format(target=target, on=on), source=src).first().asDict()