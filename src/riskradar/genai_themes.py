"""GenAI layer, parts 2 and 3 (Doc 1 section 11):
  embeddings for genai.doc_chunk, theme extraction into genai.theme_extraction_raw (3 open-weight models),
  the evaluation used in the model comparison, and gold.fact_risk_theme (2-of-3 vote, every quote verified).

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
from riskradar.dq import Check, run_checks
from riskradar.gold_common import gold, sync
from riskradar.themes import PROMPT_VERSION, build_prompt, consensus, response_format, to_page_rows, validate

EMBED_MODEL = "databricks-gte-large-en"          # 1,024 dimensions; vectors are not normalised -> cosine below
MAX_TOKENS = 2000                                # room for reasoning models (gpt-oss) before the JSON answer
MODELS = ["databricks-qwen35-122b-a10b",          # order = priority: tie-break for severity and source of the quote
          "databricks-gpt-oss-120b",
          "databricks-meta-llama-3-3-70b-instruct"]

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
WHERE c.embedding IS NOT NULL AND c.content_kind = 'text'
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
    if chunks.isEmpty():
        return {"model": model, "rows": 0, "seconds": 0.0, "endpoint_errors": 0}
    th = themes(spark, cfg)
    sql = EXTRACT_SQL.format(model=_lit_kw(model), prompt=_lit_kw(build_prompt(th)),
                             fmt=_lit_kw(response_format([t["theme_key"] for t in th])), max_tokens=MAX_TOKENS)
    t0 = time.time()
    rows = spark.sql(sql, chunks=chunks.select("chunk_id", "chunk_sha256", "chunk_text")).collect()
    secs = round(time.time() - t0, 1)
    data = [(run_id, model, r.chunk_id, PROMPT_VERSION, r.chunk_sha256,
             r.out.result if r.out else None, r.out.errorMessage if r.out else "no output", secs) for r in rows]
    src = (spark.createDataFrame(data, "run_id STRING, model STRING, chunk_id STRING, prompt_version STRING, "
                                       "chunk_sha256 STRING, response STRING, error_message STRING, run_seconds DOUBLE")
           .withColumn("extracted_at", F.current_timestamp()))
    spark.sql(RAW_DDL.format(table=raw_table(cfg)))
    spark.sql(RAW_MERGE.format(table=raw_table(cfg)), source=src)
    return {"model": model, "rows": len(rows), "seconds": secs,
            "endpoint_errors": sum(1 for d in data if d[6])}


def pending_chunks(spark: SparkSession, cfg: Config, model: str, run_id: str = PROMPT_VERSION) -> DataFrame:
    """'text' chunks this model has no good answer for yet in this run (new, changed, or an endpoint error)."""
    todo = spark.table(chunk_table(cfg)).where(F.col("content_kind") == "text")
    if not spark.catalog.tableExists(raw_table(cfg)):
        return todo
    done = (spark.table(raw_table(cfg))
            .where((F.col("run_id") == run_id) & (F.col("model") == model) & F.col("error_message").isNull())
            .select("chunk_id", "chunk_sha256"))
    return todo.join(done, ["chunk_id", "chunk_sha256"], "left_anti")


def extract_missing(spark: SparkSession, cfg: Config, run_id: str = PROMPT_VERSION) -> list[dict]:
    """The production run: every model only sees chunks it has not answered yet. Unchanged day -> no calls."""
    return [extract(spark, cfg, pending_chunks(spark, cfg, m, run_id), m, run_id) for m in MODELS]


# ----------------------------------------------------------------------------------------------- evaluation
def validated(spark: SparkSession, cfg: Config, run_id: str) -> pd.DataFrame:
    """Every raw answer of a run, validated in Python: one row per model x chunk with rows and reasons."""
    keys = {t["theme_key"] for t in themes(spark, cfg)}
    countries = {r.country_key for r in spark.table(f"{cfg.catalog}.gold.dim_country").select("country_key").collect()}
    raw = (spark.table(raw_table(cfg)).where(F.col("run_id") == run_id).alias("r")
           .join(spark.table(chunk_table(cfg)).alias("c"), ["chunk_id", "chunk_sha256"])   # answers on current text
           .select("r.model", "chunk_id", "c.doc_id", "c.page_start", "c.chunk_text", "r.response",
                   "r.error_message", "r.run_seconds").toPandas())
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


# ------------------------------------------------------------------------------------------- gold fact table
FACT_COLS = ["doc_id", "page_no", "theme_key", "country_key", "severity", "severity_rank", "evidence", "chunk_id",
             "n_chunks", "votes", "models"]
FACT_SCHEMA = ("doc_id STRING, page_no INT, theme_key STRING, country_key STRING, severity STRING, severity_rank INT, "
               "evidence STRING, chunk_id STRING, n_chunks INT, votes INT, models STRING")


def fact_ddl(cfg: Config) -> str:
    c = cfg.catalog
    fk = lambda col, dim: (f"CONSTRAINT fact_risk_theme_{col}_fk FOREIGN KEY ({col}) "
                           f"REFERENCES {c}.gold.{dim} ({col})")
    return f"""
CREATE TABLE IF NOT EXISTS {{table}} (
  doc_id STRING NOT NULL, page_no INT NOT NULL COMMENT 'PDF page of the evidence',
  theme_key STRING NOT NULL, country_key STRING NOT NULL COMMENT 'EEA when the passage names no country',
  severity STRING COMMENT 'low / medium / high (majority of the voting models)', severity_rank INT COMMENT '1 / 2 / 3',
  evidence STRING COMMENT 'Quote from the page, verified word for word against the chunk',
  chunk_id STRING COMMENT 'genai.doc_chunk the evidence comes from', n_chunks INT COMMENT 'Chunks of this page with the theme',
  votes INT COMMENT 'Models that found the theme (2 or 3)', models STRING COMMENT 'Voting models, priority order',
  prompt_version STRING, _row_hash STRING, _loaded_at TIMESTAMP,
  CONSTRAINT fact_risk_theme_pk PRIMARY KEY (doc_id, page_no, theme_key, country_key),
  {fk('doc_id', 'dim_document')}, {fk('theme_key', 'dim_risk_theme')}, {fk('country_key', 'dim_country')}
) COMMENT 'Risk themes EIOPA discusses, per document page (GenAI, 2-of-3 vote of open-weight models)'"""


FACT_KEYS = ["doc_id", "page_no", "theme_key", "country_key"]


def build_fact(spark: SparkSession, cfg: Config, run_id: str = PROMPT_VERSION) -> DataFrame:
    """Validate every answer, vote per chunk, then collapse overlapping chunks to one row per page."""
    v = validated(spark, cfg, run_id)
    v = v[v["model"].isin(MODELS)]
    chunk_rows = []
    for cid, g in v.groupby("chunk_id"):
        for r in consensus(dict(zip(g["model"], g["valid_rows"])), MODELS):
            chunk_rows.append({**r, "doc_id": g["doc_id"].iloc[0], "page_no": int(g["page_start"].iloc[0]),
                               "chunk_id": cid})
    pdf = pd.DataFrame(to_page_rows(chunk_rows), columns=FACT_COLS)
    return spark.createDataFrame(pdf, FACT_SCHEMA).withColumn("prompt_version", F.lit(run_id))


def fact_checks(cfg: Config) -> list[Check]:
    g = f"{cfg.catalog}.gold"
    return [
        Check("pk_unique", "SELECT count(*) - count(DISTINCT doc_id, page_no, theme_key, country_key) FROM {t}"),
        Check("fk_doc_id", f"SELECT count(*) FROM {{t}} f LEFT ANTI JOIN {g}.dim_document d USING (doc_id)"),
        Check("fk_theme_key", f"SELECT count(*) FROM {{t}} f LEFT ANTI JOIN {g}.dim_risk_theme d USING (theme_key)"),
        Check("fk_country_key", f"SELECT count(*) FROM {{t}} f LEFT ANTI JOIN {g}.dim_country d USING (country_key)"),
        Check("page_inside_document", f"SELECT count(*) FROM {{t}} f JOIN {g}.dim_document d USING (doc_id) "
              f"WHERE f.page_no NOT BETWEEN 1 AND d.n_pages"),
        Check("evidence_verbatim_in_chunk", f"SELECT count(*) FROM {{t}} f JOIN {chunk_table(cfg)} c USING (chunk_id) "
              f"WHERE instr(regexp_replace(c.chunk_text, '\\\\s+', ' '), f.evidence) = 0"),
        Check("at_least_two_votes", "SELECT count(*) FROM {t} WHERE votes < 2"),
        Check("severity_valid", "SELECT count(*) FROM {t} WHERE severity NOT IN ('low', 'medium', 'high') "
              "OR severity_rank <> CASE severity WHEN 'low' THEN 1 WHEN 'medium' THEN 2 ELSE 3 END"),
        Check("themes_found", "SELECT CASE WHEN count(DISTINCT theme_key) >= 5 THEN 0 ELSE 1 END FROM {t}", 0, "warn"),
    ]


def run_fact(spark: SparkSession, cfg: Config, run_id: str = PROMPT_VERSION) -> tuple[dict, list[dict]]:
    """Build, sync (insert / update / delete) and check gold.fact_risk_theme. Returns (MERGE counts, check results)."""
    t = gold(cfg, "fact_risk_theme")
    counts = sync(spark, build_fact(spark, cfg, run_id), t, FACT_KEYS, fact_ddl(cfg))
    return counts, run_checks(spark, cfg, t, fact_checks(cfg))