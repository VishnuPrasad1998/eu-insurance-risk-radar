"""Risk-theme extraction rules (Doc 1 section 11): prompt, output schema and validation. Pure Python, tested in CI.

The LLM gets one chunk and the 10 themes of gold.dim_risk_theme and must answer in a fixed JSON schema.
Nothing it returns is trusted until validate() has checked it:
  - theme_key must be one of the allowed keys, severity one of low / medium / high
  - evidence must be a quote that appears in the chunk (compared with whitespace collapsed, because PDF text
    breaks lines where the model writes spaces; case and every character are otherwise kept)
  - countries must be keys of gold.dim_country; no country named -> 'EEA' (the EIOPA aggregate)
"""
import json
import re

PROMPT_VERSION = "themes-v1"
SEVERITIES = ("low", "medium", "high")
MAX_EVIDENCE = 300
DEFAULT_COUNTRY = "EEA"


def build_prompt(themes: list[dict]) -> str:
    """Instruction text; the chunk is appended after the last line. themes: theme_key, theme_label, description."""
    lines = "\n".join(f"- {t['theme_key']}: {t['theme_label']} - {t['description']}" for t in themes)
    return (
        "You are a financial-stability analyst. Read one passage from a report by EIOPA, the European insurance "
        "supervisor, and list the risk themes the passage actually discusses.\n\n"
        f"Allowed themes (use the key before the colon):\n{lines}\n\n"
        "Rules:\n"
        "1. Only themes the passage discusses as a risk or vulnerability. A word in passing is not enough. "
        "If no theme applies, return an empty list.\n"
        "2. severity: high = described as a key, elevated or rising risk; medium = a notable risk; "
        "low = mentioned as limited, stable or easing.\n"
        f"3. evidence: copy ONE sentence or phrase from the passage, word for word, at most {MAX_EVIDENCE} "
        "characters. Do not paraphrase, shorten inside, or fix typos.\n"
        "4. countries: two-letter codes (Eurostat style: DE, FR, IT, EL for Greece, UK) of countries the passage "
        "names for this theme; an empty list if it names none.\n"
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
        key, sev, ev = it.get("theme_key"), it.get("severity"), it.get("evidence") or ""
        if key not in theme_keys:
            reasons.append(f"unknown_theme:{key}"); continue
        if key in seen:
            reasons.append(f"duplicate_theme:{key}"); continue
        if sev not in SEVERITIES:
            reasons.append(f"bad_severity:{key}"); continue
        if len(_squash(ev)) > MAX_EVIDENCE or not evidence_in_chunk(ev, chunk):
            reasons.append(f"evidence_not_in_chunk:{key}"); continue
        countries = [c for c in (it.get("countries") or []) if isinstance(c, str)]
        bad = [c for c in countries if c.upper() not in country_keys]
        if bad:
            reasons.append(f"unknown_country:{key}:{','.join(bad)}")
        good = sorted({c.upper() for c in countries if c.upper() in country_keys}) or [DEFAULT_COUNTRY]
        seen.add(key)
        rows += [{"theme_key": key, "severity": sev, "evidence": _squash(ev), "country_key": c} for c in good]
    return rows, reasons