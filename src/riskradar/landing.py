"""Helpers for the landing zone layout: raw/<source>/ingest_date=YYYY-MM-DD/<file>."""
import re
from datetime import date

_PATH = re.compile(r"/raw/([^/]+)/ingest_date=(\d{4}-\d{2}-\d{2})/([^/]+)$")


def parse_landing_path(path: str) -> tuple[str, date, str]:
    """'.../raw/eiopa_fsr/ingest_date=2026-11-21/x.xlsb' -> ('eiopa_fsr', date(2026, 11, 21), 'x.xlsb')."""
    m = _PATH.search(path)
    if not m:
        raise ValueError(f"Unexpected landing path: {path}")
    return m.group(1), date.fromisoformat(m.group(2)), m.group(3)