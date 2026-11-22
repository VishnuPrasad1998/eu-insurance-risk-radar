"""Risk-theme extraction rules (Doc 1 section 11): prompt, output schema, validation and the 2-of-3 vote.
Pure Python, tested in CI.

The LLM gets one chunk and the themes of gold.dim_risk_theme and must answer in a fixed JSON schema.
Nothing it returns is trusted until validate() has checked it:
  - theme_key must be one of the allowed keys, severity one of low / medium / high
  - evidence must be 40-300 characters and appear in the chunk (compared with whitespace collapsed, because
    PDF text breaks lines where the model writes spaces; case and every character are otherwise kept)
  - countries must be keys of gold.dim_country (GB -> UK, GR -> EL first); no country named -> 'EEA'
consensus() then keeps a theme only if at least two models found it with valid evidence.
"""
import json
import re
from collections import Counter

PROMPT_VERSION = "themes-v2"
SEVERITIES = ("low", "medium", "high")
SEVERITY_RANK = {"low": 1, "medium": 2, "high": 3}
MIN_EVIDENCE, MAX_EVIDENCE = 40, 300
DEFAULT_COUNTRY = "EEA"
COUNTRY_ALIASES = {"GB": "UK", "GR": "EL"}          # ISO codes -> the Eurostat codes used in dim_country


def build_prompt(themes: list[dict]) -> str:
    """Instruction text; the chunk is appended after the last line. themes: theme_key, theme_label, description."""
    lines = "\n".join(f"- {t['theme_key']}: {t['theme_label']} - {t['description']}" for t in themes)
    return (
        "You are a financial-stability analyst. Read one passage from a report by EIOPA, the European insurance "
        "supervisor, and list the risk themes the passage actually discusses.\n\n"
        f"Allowed themes (use the key before the colon):\n{lines}\n\n"
        "Rules:\n"
        "1. Only themes the passage discusses as a risk or vulnerability. A word in passing is not enough. "
        "A table of contents, figure captions, chart labels, source notes or footnotes are not a discussion. "
        "If no theme applies, return an empty list.\n"
        "2. severity: high = described as a key, elevated or rising risk; medium = a notable risk; "
        "low = mentioned as limited, stable or easing.\n"
        f"3. evidence: copy ONE complete sentence or clause from the passage, word for word, between "
        f"{MIN_EVIDENCE} and {MAX_EVIDENCE} characters. Do not paraphrase, shorten inside, or fix typos.\n"
        "4. countries: two-letter Eurostat codes (DE, FR, IT, EL for Greece, UK for the United Kingdom) of "
        "European countries the passage names for this theme; an empty list if it names none.\n"
        "5. Each theme at most once.\n\n"
        "PASSAGE:\n"
    )


def response_format(theme_keys: list[str]) -> str:
    """JSON-schema response format for ai_query (strict structured output)."""
    item = {"type": "object",
            "properties": {"theme_key": {"type": "string", "enum": list(theme_keys)},
                           "severity": {"type": "string", "enum": list(SEVERITIES)},
                           "evidence": {"type": "string"},
                           "countries": {"type": "array", "items": {"type": "string"}}},
            "required": ["theme_key", "severity", "evidence", "countries"],
            "additionalProperties": False}
    schema = {"type": "object", "properties": {"themes": {"type": "array", "items": item}},
              "required": ["themes"], "additionalProperties": False}
    return json.dumps({"type": "json_schema",
                       "json_schema": {"name": "risk_themes", "schema": schema, "strict": True}})


def _squash(text: str) -> str:
    return re.sub(r"\s+", " ", text or "").strip()


def evidence_in_chunk(evidence: str, chunk: str) -> bool:
    e = _squash(evidence)
    return bool(e) and e in _squash(chunk)


def validate(response: str | None, chunk: str, theme_keys: set, country_keys: set) -> tuple[list[dict], list[str]]:
    """Parse one model response. Returns (valid theme rows, rejection reasons). One row per theme x country."""
    if not response:
        return [], ["empty_response"]
    try:
        data = json.loads(response)
    except (TypeError, ValueError):
        return [], ["invalid_json"]
    items = data.get("themes") if isinstance(data, dict) else None
    if not isinstance(items, list):
        return [], ["no_themes_list"]
    rows, reasons, seen = [], [], set()
    for it in items:
        if not isinstance(it, dict):
            reasons.append("item_not_object"); continue
        key, sev, ev = it.get("theme_key"), it.get("severity"), _squash(it.get("evidence") or "")
        if key not in theme_keys:
            reasons.append(f"unknown_theme:{key}"); continue
        if key in seen:
            reasons.append(f"duplicate_theme:{key}"); continue
        if sev not in SEVERITIES:
            reasons.append(f"bad_severity:{key}"); continue
        if len(ev) < MIN_EVIDENCE:
            reasons.append(f"evidence_too_short:{key}"); continue
        if len(ev) > MAX_EVIDENCE or not evidence_in_chunk(ev, chunk):
            reasons.append(f"evidence_not_in_chunk:{key}"); continue
        codes = [COUNTRY_ALIASES.get(c.strip().upper(), c.strip().upper())
                 for c in (it.get("countries") or []) if isinstance(c, str)]
        bad = [c for c in codes if c not in country_keys]
        if bad:
            reasons.append(f"unknown_country:{key}:{','.join(bad)}")
        good = sorted({c for c in codes if c in country_keys}) or [DEFAULT_COUNTRY]
        seen.add(key)
        rows += [{"theme_key": key, "severity": sev, "evidence": ev, "country_key": c} for c in good]
    return rows, reasons


def consensus(per_model: dict[str, list[dict]], priority: list[str], min_votes: int = 2) -> list[dict]:
    """2-of-3 vote on one chunk. per_model: model -> its validated rows (from validate()).

    A theme is kept if at least `min_votes` models found it. Severity = the most frequent one; on a tie, the
    severity of the first model in `priority` that voted. Evidence = that model's quote. A country is kept if at
    least `min_votes` models named it; otherwise the theme is attributed to 'EEA'.
    """
    votes: dict[str, dict[str, list[dict]]] = {}
    for model, rows in per_model.items():
        for r in rows:
            votes.setdefault(r["theme_key"], {}).setdefault(model, []).append(r)
    out = []
    for key in sorted(votes):
        by_model = votes[key]
        if len(by_model) < min_votes:
            continue
        models = [m for m in priority if m in by_model] + sorted(m for m in by_model if m not in priority)
        sev = Counter(by_model[m][0]["severity"] for m in models)
        top = max(sev.values())
        tied = [s for s, n in sev.items() if n == top]
        severity = tied[0] if len(tied) == 1 else by_model[models[0]][0]["severity"]
        named = Counter(c for m in models for c in {r["country_key"] for r in by_model[m]} if c != DEFAULT_COUNTRY)
        countries = sorted(c for c, n in named.items() if n >= min_votes) or [DEFAULT_COUNTRY]
        for c in countries:
            out.append({"theme_key": key, "country_key": c, "severity": severity,
                        "evidence": by_model[models[0]][0]["evidence"], "votes": len(models),
                        "models": ",".join(models)})
    return out


def to_page_rows(chunk_rows: list[dict]) -> list[dict]:
    """Chunk results -> the gold grain doc x page x theme x country. Overlapping chunks of one page can find the
    same theme twice; the row with the most votes, then the highest severity, then the first chunk wins."""
    best: dict[tuple, dict] = {}
    chunks: dict[tuple, set] = {}
    for r in sorted(chunk_rows, key=lambda r: r["chunk_id"]):
        k = (r["doc_id"], r["page_no"], r["theme_key"], r["country_key"])
        chunks.setdefault(k, set()).add(r["chunk_id"])
        cur = best.get(k)
        if cur is None or (r["votes"], SEVERITY_RANK[r["severity"]]) > (cur["votes"], SEVERITY_RANK[cur["severity"]]):
            best[k] = r
    return [{**best[k], "severity_rank": SEVERITY_RANK[best[k]["severity"]], "n_chunks": len(chunks[k])}
            for k in sorted(best)]