"""Bronze for PDFs: one row per page with its raw text, plus one row per delivered file."""
import hashlib
from datetime import datetime, timezone

import pandas as pd
from pyspark.sql import DataFrame, SparkSession

from riskradar.bronze_excel import parse_landing_path
from riskradar.config import Config
from riskradar.pdf_pages import pages, pdf_info

PAGE_COLS = ["source", "file_name", "page_num", "page_count", "text", "char_count",
             "content_sha256", "_source_file", "_ingest_date", "_ingested_at"]
PAGE_SCHEMA = ("source STRING, file_name STRING, page_num INT, page_count INT, text STRING, char_count INT, "
               "content_sha256 STRING, _source_file STRING, _ingest_date DATE, _ingested_at TIMESTAMP")
FILE_COLS = ["source", "file_name", "file_size_bytes", "file_modified_at", "content_sha256", "pdf_title",
             "page_count", "pages_extracted", "_source_file", "_ingest_date", "_ingested_at"]
FILE_SCHEMA = ("source STRING, file_name STRING, file_size_bytes BIGINT, file_modified_at TIMESTAMP, "
               "content_sha256 STRING, pdf_title STRING, page_count INT, pages_extracted BOOLEAN, "
               "_source_file STRING, _ingest_date DATE, _ingested_at TIMESTAMP")


def pdf_targets(cfg: Config) -> tuple[str, str, str]:
    """Return (files table, pages table, checkpoint folder)."""
    return (f"{cfg.catalog}.bronze.pdf_files",
            f"{cfg.catalog}.bronze.pdf_pages",
            f"{cfg.checkpoint_volume}/bronze/pdf")


def read_pdf_files(spark: SparkSession, cfg: Config) -> DataFrame:
    """Auto Loader over every source folder under landing/raw, keeping only PDFs."""
    _, _, chk = pdf_targets(cfg)
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "binaryFile")
            .option("cloudFiles.schemaLocation", f"{chk}/schema")
            .option("cloudFiles.maxFilesPerTrigger", 1)
            .option("pathGlobFilter", "*.pdf")
            .load(f"{cfg.landing_volume}/"))


def _extracted_hashes(spark: SparkSession, files_table: str) -> set:
    if not spark.catalog.tableExists(files_table):
        return set()
    rows = spark.table(files_table).where("pages_extracted").select("content_sha256").distinct().collect()
    return {r[0] for r in rows}


def _append(df: DataFrame, table: str, app_id: str, batch_id: int) -> None:
    """Idempotent append: Delta skips a (txnAppId, txnVersion) pair it has already committed."""
    (df.write.format("delta").mode("append")
       .option("txnAppId", app_id)
       .option("txnVersion", batch_id)
       .saveAsTable(table))


def pdf_batch(cfg: Config, app_id_suffix: str = "v1"):
    """Build the foreachBatch function: extract pages of new content, record every file."""
    files_table, pages_table, _ = pdf_targets(cfg)
    app_id = f"riskradar-bronze-pdf-{app_id_suffix}"

    def _fn(batch_df: DataFrame, batch_id: int) -> None:
        spark = batch_df.sparkSession
        seen = _extracted_hashes(spark, files_table)
        now = datetime.now(timezone.utc)
        page_rows, file_rows = [], []
        for f in batch_df.select("path", "length", "modificationTime", "content").collect():
            data = bytes(f.content)
            source, ingest_date, name = parse_landing_path(f.path)
            sha = hashlib.sha256(data).hexdigest()
            page_count, title = pdf_info(data)
            is_new = sha not in seen
            if is_new:                                   # same bytes as an earlier delivery -> no new pages
                for num, total, text in pages(data):
                    page_rows.append((source, name, num, total, text, len(text), sha, f.path, ingest_date, now))
                seen.add(sha)
            file_rows.append((source, name, f.length, f.modificationTime, sha, title, page_count, is_new,
                              f.path, ingest_date, now))
        if page_rows:
            _append(spark.createDataFrame(pd.DataFrame(page_rows, columns=PAGE_COLS), PAGE_SCHEMA),
                    pages_table, f"{app_id}-pages", batch_id)
        if file_rows:
            _append(spark.createDataFrame(pd.DataFrame(file_rows, columns=FILE_COLS), FILE_SCHEMA),
                    files_table, f"{app_id}-files", batch_id)

    return _fn


def ingest_pdf(spark: SparkSession, cfg: Config) -> dict:
    """Process every new PDF in landing, then stop (availableNow)."""
    files_table, pages_table, chk = pdf_targets(cfg)
    (read_pdf_files(spark, cfg).writeStream
        .foreachBatch(pdf_batch(cfg))
        .option("checkpointLocation", f"{chk}/checkpoint")
        .trigger(availableNow=True)
        .start()
        .awaitTermination())
    out = {}
    for t in (files_table, pages_table):
        if spark.catalog.tableExists(t):
            spark.sql(f"ALTER TABLE {t} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
            out[t] = spark.table(t).count()
    return out