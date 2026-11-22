"""GenAI layer, part 2: embeddings for genai.doc_chunk, theme extraction into genai.theme_extraction_raw,
and the evaluation used to choose the extraction model (Doc 1 section 11).

All model calls go through ai_query to Databricks-hosted endpoints (pay-per-token). Results are collected to
the driver first (355 chunks at most) and then MERGEd, so a model is called exactly once per row and a
rerun with the same run_id rewrites nothing.
"""
import itertools
import json
import time

import pandas as pd
from pyspark.sql import DataFrame, SparkSession, functions as F

from riskradar.config import Config
from riskradar.themes import PROMPT_VERSION, build_prompt, response_format, validate

EMBED_MODEL = "databricks-gte-large-en"          # 1,024 dimensions; vectors are not normalised -> cosine below
MAX_TOKENS = 2000                                # room for reasoning models (gpt-oss) before the JSON answer

RAW_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
  run_id STRING NOT NULL COMMENT 'Free label of the run, e.g. bakeoff-2026-11-22 or full-2026-11-23',
  model STRING NOT NULL COMMENT 'Serving endpoint name',
  chunk_id STRING NOT NULL COMMENT 'genai.doc_chunk.chunk_id',
  prompt_version STRING, chunk_sha256 STRING COMMENT 'Chunk text the model saw',
  response STRING COMMENT 'Raw JSON answer of the model, unvalidated',
  error_message STRING COMMENT 'Endpoint error for this row (ai_query failOnError => false)',
  run_seconds DOUBLE COMMENT 'Wall time of the whole model call for this run',
  extracted_at TIMESTAMP,
  CONSTRAINT theme_extraction_raw_pk PRIMARY KEY (run_id, model, chunk_id)
) TBLPROPERTIES (delta.enableChangeDataFeed = true)
COMMENT 'Unvalidated LLM output, one row per run x model x chunk. Validation happens before gold.'"""


def chunk_table(cfg: Config) -> str:
    return f"{cfg.catalog}.genai.doc_chunk"


def raw_table(cfg: Config) -> str:
    return f"{cfg.catalog}.genai.theme_extraction_raw"


def _lit(text: str) -> str:
    """Python string -> Spark SQL string literal."""
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


def _lit_kw(text: str) -> str:
    """Literal for SQL that spark.sql(..., df=...) formats again: braces are doubled so JSON survives."""
    return _lit(text).replace("{", "{{").replace("}", "}}")


# ----------------------------------------------------------------------------------------------- embeddings
EMBED_SQL = """
SELECT chunk_id, chunk_sha256, CAST(ai_query({model}, chunk_text) AS ARRAY<FLOAT>) AS embedding
FROM {table} WHERE embedding IS NULL
"""
EMBED_MERGE = """
MERGE INTO {table} AS t
USING {{source}} AS s
ON t.chunk_id = s.chunk_id AND t.chunk_sha256 = s.chunk_sha256
WHEN MATCHED THEN UPDATE SET t.embedding = s.embedding, t.embedding_model = {model}
"""


def embed_missing(spark: SparkSession, cfg: Config, model: str = EMBED_MODEL) -> dict:
    """Embed every chunk whose embedding is NULL (new or changed text). Nothing to do -> no model call."""
    t = chunk_table(cfg)
    rows = spark.sql(EMBED_SQL.format(model=_lit(model), table=t)).collect()
    if not rows:
        return {"embedded": 0}
    src = spark.createDataFrame(rows, "chunk_id STRING, chunk_sha256 STRING, embedding ARRAY<FLOAT>")
    out = spark.sql(EMBED_MERGE.format(table=t, model=_lit_kw(model)), source=src).first().asDict()
    return {"embedded": len(rows), **out}


SEARCH_SQL = """
WITH q AS (SELECT CAST(ai_query({model}, {question}) AS ARRAY<FLOAT>) AS v)
SELECT c.chunk_id, c.page_start AS page, left(c.chunk_text, 200) AS snippet,
       aggregate(zip_with(c.embedding, q.v, (a, b) -> a * b), 0D, (acc, x) -> acc + x)
       / (sqrt(aggregate(c.embedding, 0D, (acc, x) -> acc + x * x)) * sqrt(aggregate(q.v, 0D, (acc, x) -> acc + x * x)))
         AS cosine
FROM {table} c CROSS JOIN q
WHERE c.embedding IS NOT NULL
ORDER BY cosine DESC
LIMIT {k}
"""


def search(spark: SparkSession, cfg: Config, question: str, k: int = 3, model: str = EMBED_MODEL) -> DataFrame:
    """Top-k chunks by cosine similarity (brute force over a few hundred vectors, no index needed)."""
    return spark.sql(SEARCH_SQL.format(model=_lit(model), question=_lit(question), table=chunk_table(cfg), k=int(k)))


# ----------------------------------------------------------------------------------------- theme extraction
EXTRACT_SQL = """
SELECT c.chunk_id, c.chunk_sha256,
       ai_query({model}, concat({prompt}, c.chunk_text),
                responseFormat => {fmt},
                modelParameters => named_struct('max_tokens', {max_tokens}, 'temperature', 0.0),
                failOnError => false) AS out
FROM {{chunks}} c
"""
RAW_MERGE = """
MERGE INTO {table} AS t
USING {{source}} AS s
ON t.run_id = s.run_id AND t.model = s.model AND t.chunk_id = s.chunk_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
"""


def themes(spark: SparkSession, cfg: Config) -> list[dict]:
    return [r.asDict() for r in spark.table(f"{cfg.catalog}.gold.dim_risk_theme")
            .select("theme_key", "theme_label", "description").orderBy("theme_key").collect()]


def sample_chunks(spark: SparkSession, cfg: Config, n: int = 20, doc_id: str = "eiopa_fsr_june_2026") -> DataFrame:
    """A fixed, repeatable sample: the same n chunks every time (hash order), skipping short page tails."""
    return (spark.table(chunk_table(cfg)).where((F.col("doc_id") == doc_id) & (F.col("char_count") >= 400))
            .orderBy(F.xxhash64("chunk_id")).limit(n))


def extract(spark: SparkSession, cfg: Config, chunks: DataFrame, model: str, run_id: str) -> dict:
    """Call one model on the given chunks and store the raw answers. Same run_id + model -> rows are replaced."""
    th = themes(spark, cfg)
    sql = EXTRACT_SQL.format(model=_lit_kw(model), prompt=_lit_kw(build_prompt(th)),
                             fmt=_lit_kw(response_format([t["theme_key"] for t in th])), max_tokens=MAX_TOKENS)
    t0 = time.time()
    rows = spark.sql(sql, chunks=chunks.select("chunk_id", "chunk_sha256", "chunk_text")).collect()
    secs = round(time.time() - t0, 1)
    data = [(run_id, model, r.chunk_id, PROMPT_VERSION, r.chunk_sha256,
             r.out.response if r.out else None, r.out.errorMessage if r.out else "no output", secs) for r in rows]
    src = (spark.createDataFrame(data, "run_id STRING, model STRING, chunk_id STRING, prompt_version STRING, "
                                       "chunk_sha256 STRING, response STRING, error_message STRING, run_seconds DOUBLE")
           .withColumn("extracted_at", F.current_timestamp()))
    spark.sql(RAW_DDL.format(table=raw_table(cfg)))
    spark.sql(RAW_MERGE.format(table=raw_table(cfg)), source=src)
    return {"model": model, "rows": len(rows), "seconds": secs,
            "endpoint_errors": sum(1 for d in data if d[6])}


# ----------------------------------------------------------------------------------------------- evaluation
def validated(spark: SparkSession, cfg: Config, run_id: str) -> pd.DataFrame:
    """Every raw answer of a run, validated in Python: one row per model x chunk with rows and reasons."""
    keys = {t["theme_key"] for t in themes(spark, cfg)}
    countries = {r.country_key for r in spark.table(f"{cfg.catalog}.gold.dim_country").select("country_key").collect()}
    raw = (spark.table(raw_table(cfg)).where(F.col("run_id") == run_id).alias("r")
           .join(spark.table(chunk_table(cfg)).alias("c"), "chunk_id")
           .select("r.model", "chunk_id", "c.page_start", "c.chunk_text", "r.response", "r.error_message",
                   "r.run_seconds").toPandas())
    out = []
    for r in raw.to_dict("records"):
        rows, reasons = validate(r["response"], r["chunk_text"], keys, countries)
        out.append({**r, "valid_rows": rows, "reasons": reasons,
                    "themes": sorted({x["theme_key"] for x in rows})})
    return pd.DataFrame(out)


def _n_returned(response) -> int:
    try:
        items = json.loads(response).get("themes", [])
        return len(items) if isinstance(items, list) else 0
    except (TypeError, ValueError, AttributeError):
        return 0


def scorecard(v: pd.DataFrame) -> pd.DataFrame:
    """Per model: errors, how many themes survived validation, why the others failed, speed."""
    recs = []
    for model, g in v.groupby("model"):
        reasons = list(itertools.chain.from_iterable(g["reasons"]))
        returned = int(g["response"].map(_n_returned).sum())
        kept = int(g["themes"].map(len).sum())
        recs.append({"model": model, "chunks": len(g),
                     "endpoint_errors": int(g["error_message"].notna().sum()),
                     "invalid_json": reasons.count("invalid_json"),
                     "themes_returned": returned, "themes_valid": kept,
                     "valid_pct": round(100 * kept / returned, 1) if returned else None,
                     "evidence_rejects": sum(r.startswith("evidence_not_in_chunk") for r in reasons),
                     "unknown_country": sum(r.startswith("unknown_country") for r in reasons),
                     "chunks_with_no_theme": int((g["themes"].map(len) == 0).sum()),
                     "seconds": float(g["run_seconds"].max())})
    return pd.DataFrame(recs).sort_values("model")


def agreement(v: pd.DataFrame) -> pd.DataFrame:
    """Mean Jaccard overlap of the theme sets two models found for the same chunk (1.0 = identical)."""
    sets = {m: dict(zip(g["chunk_id"], g["themes"].map(set))) for m, g in v.groupby("model")}
    recs = []
    for a, b in itertools.combinations(sorted(sets), 2):
        common = sets[a].keys() & sets[b].keys()
        j = [len(sets[a][c] & sets[b][c]) / len(sets[a][c] | sets[b][c]) if sets[a][c] | sets[b][c] else 1.0
             for c in common]
        recs.append({"model_a": a, "model_b": b, "chunks": len(common), "mean_jaccard": round(sum(j) / len(j), 3)})
    return pd.DataFrame(recs)