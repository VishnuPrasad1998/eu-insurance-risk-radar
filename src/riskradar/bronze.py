"""Bronze ingestion with Auto Loader: files as delivered, every column STRING, plus lineage columns."""
import re
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession, functions as F

from riskradar.config import Config


@dataclass(frozen=True)
class CsvSource:
    table: str                # bronze table name
    folder: str               # folder under landing/raw
    file_glob: str            # file name filter inside that folder
    encoding: str = "UTF-8"


CSV_SOURCES = [
    CsvSource("ecb_yield_10y", "ecb", "ecb_yield_10y_aaa.csv"),
    CsvSource("ecb_hicp", "ecb", "ecb_hicp.csv"),
    CsvSource("eiopa_sq_balance_sheet", "eiopa_stats", "SQ_Balance_Sheet.csv", "windows-1252"),
    CsvSource("eiopa_sq_own_funds", "eiopa_stats", "SQ_Own_Funds.csv"),
    CsvSource("eiopa_sq_premiums_claims_expenses", "eiopa_stats", "SQ_Premiums_Claims_Expenses.csv"),
]


def snake(name: str) -> str:
    """'Date of extraction (yyyymmdd)' -> 'date_of_extraction'. Leaves '_rescued_data' alone."""
    if name.startswith("_"):
        return name
    name = re.sub(r"\(.*?\)", "", name)
    return re.sub(r"[^0-9a-zA-Z]+", "_", name).strip("_").lower()


def targets(cfg: Config, src: CsvSource) -> tuple[str, str, str]:
    """Return (source folder, bronze table, checkpoint folder) for one source."""
    return (f"{cfg.landing_volume}/{src.folder}/",
            f"{cfg.catalog}.bronze.{src.table}",
            f"{cfg.checkpoint_volume}/bronze/{src.table}")


def preview(spark: SparkSession, cfg: Config, src: CsvSource) -> DataFrame:
    """Plain batch read of the delivered files: for looking only, writes nothing."""
    path = f"{cfg.landing_volume}/{src.folder}/*/{src.file_glob}"
    return spark.read.option("header", "true").option("encoding", src.encoding).csv(path)


def read_raw(spark: SparkSession, cfg: Config, src: CsvSource) -> DataFrame:
    """Auto Loader stream over every ingest_date folder. Nothing runs until it is written."""
    folder, _, chk = targets(cfg, src)
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("cloudFiles.schemaLocation", f"{chk}/schema")
            .option("cloudFiles.inferColumnTypes", "false")      # bronze = all STRING
            .option("header", "true")
            .option("encoding", src.encoding)
            .option("pathGlobFilter", src.file_glob)
            .load(folder))


def add_lineage(raw: DataFrame) -> DataFrame:
    """Clean column names (values untouched) and add lineage columns."""
    data_cols = [c for c in raw.columns if c not in ("_rescued_data", "ingest_date")]
    renamed = [snake(c) for c in data_cols]
    if len(set(renamed)) != len(renamed):
        raise ValueError(f"Column names collide after cleaning: {renamed}")
    return raw.select(
        *[F.col(f"`{c}`").alias(n) for c, n in zip(data_cols, renamed)],
        *([F.col("_rescued_data")] if "_rescued_data" in raw.columns else []),
        F.col("_metadata.file_path").alias("_source_file"),
        F.current_timestamp().alias("_ingested_at"),
        F.to_date(F.regexp_extract(F.col("_metadata.file_path"),
                                   r"ingest_date=(\d{4}-\d{2}-\d{2})", 1)).alias("_ingest_date"),
    )


def write_bronze(spark: SparkSession, df: DataFrame, table: str, chk: str) -> int:
    """Append new files to the bronze table, then stop. Returns the table's total row count."""
    (df.writeStream
       .option("checkpointLocation", f"{chk}/checkpoint")
       .option("mergeSchema", "true")
       .trigger(availableNow=True)
       .toTable(table)
       .awaitTermination())
    spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
    return spark.table(table).count()


def ingest_csv(spark: SparkSession, cfg: Config, src: CsvSource) -> dict:
    """All steps for one source. Used by the job and by the 'all sources' cell."""
    _, table, chk = targets(cfg, src)
    rows = write_bronze(spark, add_lineage(read_raw(spark, cfg, src)), table, chk)
    return {"table": table, "rows": rows}

# ---------------------------------------------------------------- whole-file sources (JSON now; XLSX/ZIP/PDF later)
@dataclass(frozen=True)
class FileSource:
    table: str                # bronze table name
    folder: str               # folder under landing/raw
    file_glob: str            # file name filter inside that folder
    as_text: bool = False     # True: decode bytes to UTF-8 text (JSON); False: keep raw bytes


JSON_SOURCES = [
    FileSource("eurostat_gdp", "eurostat", "eurostat_gdp.json", as_text=True),
    FileSource("eurostat_population", "eurostat", "eurostat_population.json", as_text=True),
    FileSource("eurostat_gdp_deflator", "eurostat", "eurostat_gdp_deflator.json", as_text=True),
]


def read_files(spark: SparkSession, cfg: Config, src: FileSource) -> DataFrame:
    """Auto Loader in binaryFile mode: one row per file (path, modificationTime, length, content)."""
    folder, _, chk = targets(cfg, src)
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "binaryFile")
            .option("cloudFiles.schemaLocation", f"{chk}/schema")
            .option("pathGlobFilter", src.file_glob)
            .load(folder))


def add_file_lineage(raw: DataFrame, as_text: bool) -> DataFrame:
    """Keep the file content (as text or bytes) plus file metadata and lineage."""
    body = (F.decode(F.col("content"), "UTF-8").alias("json_text") if as_text
            else F.col("content").alias("file_content"))
    return raw.select(
        body,
        F.col("length").alias("file_size_bytes"),
        F.col("modificationTime").alias("file_modified_at"),
        F.col("path").alias("_source_file"),
        F.current_timestamp().alias("_ingested_at"),
        F.to_date(F.regexp_extract(F.col("path"), r"ingest_date=(\d{4}-\d{2}-\d{2})", 1)).alias("_ingest_date"),
    )


def ingest_file(spark: SparkSession, cfg: Config, src: FileSource) -> dict:
    """All steps for one whole-file source."""
    _, table, chk = targets(cfg, src)
    rows = write_bronze(spark, add_file_lineage(read_files(spark, cfg, src), src.as_text), table, chk)
    return {"table": table, "rows": rows}