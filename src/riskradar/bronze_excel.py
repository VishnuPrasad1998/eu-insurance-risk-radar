"""Bronze for spreadsheet-like files (.xlsx, .xlsb, .zip): one row per non-empty cell.

Why a cell dump: these workbooks have titles, merged headers and many sheets, so no single
table schema fits. Bronze keeps every cell with its address; silver picks the cells it needs.
"""
import hashlib
import re
from datetime import date, datetime, timezone

import pandas as pd
from pyspark.sql import DataFrame, SparkSession

from riskradar.config import Config
from riskradar.excel_cells import content_sha256, dump

EXCEL_GLOB = "*.{xlsx,xlsb,zip}"                       # leaf file names only; CSV/JSON/PDF have their own streams
MEMBER_FILTER = {"eiopa_rfr": "*_Term_Structures.xlsx"}  # other sources: every tabular member ("*")
_PATH = re.compile(r"/raw/([^/]+)/ingest_date=(\d{4}-\d{2}-\d{2})/([^/]+)$")

CELL_COLS = ["source", "file_name", "member", "sheet", "row_idx", "col_idx", "value", "value_type",
             "content_sha256", "_source_file", "_ingest_date", "_ingested_at"]
CELL_SCHEMA = ("source STRING, file_name STRING, member STRING, sheet STRING, row_idx INT, col_idx INT, "
               "value STRING, value_type STRING, content_sha256 STRING, _source_file STRING, "
               "_ingest_date DATE, _ingested_at TIMESTAMP")
FILE_COLS = ["source", "file_name", "file_size_bytes", "file_modified_at", "file_sha256", "content_sha256",
             "cells_dumped", "cell_count", "_source_file", "_ingest_date", "_ingested_at"]
FILE_SCHEMA = ("source STRING, file_name STRING, file_size_bytes BIGINT, file_modified_at TIMESTAMP, "
               "file_sha256 STRING, content_sha256 STRING, cells_dumped BOOLEAN, cell_count BIGINT, "
               "_source_file STRING, _ingest_date DATE, _ingested_at TIMESTAMP")


def excel_targets(cfg: Config) -> tuple[str, str, str]:
    """Return (files table, cells table, checkpoint folder)."""
    return (f"{cfg.catalog}.bronze.excel_files",
            f"{cfg.catalog}.bronze.excel_cells",
            f"{cfg.checkpoint_volume}/bronze/excel")


def parse_landing_path(path: str) -> tuple[str, date, str]:
    """'.../raw/eiopa_fsr/ingest_date=2026-11-21/x.xlsb' -> ('eiopa_fsr', date(2026, 11, 21), 'x.xlsb')."""
    m = _PATH.search(path)
    if not m:
        raise ValueError(f"Unexpected landing path: {path}")
    return m.group(1), date.fromisoformat(m.group(2)), m.group(3)


def dump_file(path: str, data: bytes):
    """Debug helper: (source, ingest_date, file_name, member_glob, cells generator) for one landing file."""
    source, ingest_date, name = parse_landing_path(path)
    glob = MEMBER_FILTER.get(source, "*")
    return source, ingest_date, name, glob, dump(name, data, glob)


def read_excel_files(spark: SparkSession, cfg: Config) -> DataFrame:
    """Auto Loader over every source folder under landing/raw, keeping only spreadsheet-like files."""
    _, _, chk = excel_targets(cfg)
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "binaryFile")
            .option("cloudFiles.schemaLocation", f"{chk}/schema")
            .option("cloudFiles.maxFilesPerTrigger", 1)     # one workbook per micro-batch: bounded driver memory
            .option("pathGlobFilter", EXCEL_GLOB)
            .load(f"{cfg.landing_volume}/"))


def _dumped_hashes(spark: SparkSession, files_table: str) -> set:
    if not spark.catalog.tableExists(files_table):
        return set()
    rows = spark.table(files_table).where("cells_dumped").select("content_sha256").distinct().collect()
    return {r[0] for r in rows}


def _append(df: DataFrame, table: str, app_id: str, batch_id: int) -> None:
    """Idempotent append: Delta skips a (txnAppId, txnVersion) pair it has already committed."""
    (df.write.format("delta").mode("append")
       .option("txnAppId", app_id)
       .option("txnVersion", batch_id)
       .saveAsTable(table))


def dump_batch(cfg: Config, app_id_suffix: str = "v1"):
    """Build the foreachBatch function: dump cells of new content, record every file.

    app_id_suffix: change it (v2, v3 ...) if you ever delete the checkpoint, because batch ids
    restart at 0 and Delta would otherwise skip the "already committed" versions.
    """
    files_table, cells_table, _ = excel_targets(cfg)
    app_id = f"riskradar-bronze-excel-{app_id_suffix}"

    def _fn(batch_df: DataFrame, batch_id: int) -> None:
        spark = batch_df.sparkSession
        seen = _dumped_hashes(spark, files_table)
        now = datetime.now(timezone.utc)
        cells, files = [], []
        for f in batch_df.select("path", "length", "modificationTime", "content").collect():
            data = bytes(f.content)
            source, ingest_date, name = parse_landing_path(f.path)
            glob = MEMBER_FILTER.get(source, "*")
            sha = content_sha256(name, data, glob)
            is_new = sha not in seen
            n = 0
            if is_new:                                   # same content as an earlier delivery -> no new cells
                for member, sheet, r, c, v, t in dump(name, data, glob):
                    cells.append((source, name, member, sheet, r, c, v, t, sha, f.path, ingest_date, now))
                    n += 1
                seen.add(sha)
            files.append((source, name, f.length, f.modificationTime, hashlib.sha256(data).hexdigest(),
                          sha, is_new, n, f.path, ingest_date, now))
        if cells:
            _append(spark.createDataFrame(pd.DataFrame(cells, columns=CELL_COLS), CELL_SCHEMA),
                    cells_table, f"{app_id}-cells", batch_id)
        if files:
            _append(spark.createDataFrame(pd.DataFrame(files, columns=FILE_COLS), FILE_SCHEMA),
                    files_table, f"{app_id}-files", batch_id)

    return _fn


def ingest_excel(spark: SparkSession, cfg: Config) -> dict:
    """Process every new spreadsheet-like file in landing, then stop (availableNow)."""
    files_table, cells_table, chk = excel_targets(cfg)
    (read_excel_files(spark, cfg).writeStream
        .foreachBatch(dump_batch(cfg))
        .option("checkpointLocation", f"{chk}/checkpoint")
        .trigger(availableNow=True)
        .start()
        .awaitTermination())
    out = {}
    for t in (files_table, cells_table):
        if spark.catalog.tableExists(t):
            spark.sql(f"ALTER TABLE {t} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
            out[t] = spark.table(t).count()
    return out