"""JSON-stat 2.0 decoder (Doc 1 rule C14): flat value index -> one record per observation.

Pure Python (no Spark). Works for sparse values (dict) and dense values (list).
"""
import json
from math import prod


def _codes(dimension: dict) -> list[str]:
    """Category codes of one dimension, in index order."""
    index = dimension["category"]["index"]
    if isinstance(index, list):                              # dense form: ["DE", "FR", ...]
        return index
    return [code for code, _ in sorted(index.items(), key=lambda kv: kv[1])]


def _status(doc: dict, i: int):
    """Status flag of observation i; JSON-stat allows a dict, a list or one string for all."""
    s = doc.get("status")
    if isinstance(s, dict):
        return s.get(str(i))
    if isinstance(s, list):
        return s[i] if i < len(s) else None
    return s


def decode(text: str):
    """Yield (flat_index, {dim: code}, value, status) for every non-null value."""
    doc = json.loads(text)
    ids, size = doc["id"], doc["size"]
    codes = [_codes(doc["dimension"][d]) for d in ids]
    stride = [prod(size[k + 1:]) for k in range(len(size))]   # row-major: last dimension changes fastest
    values = doc["value"]
    items = values.items() if isinstance(values, dict) else enumerate(values)
    for key, v in items:
        if v is None:
            continue
        i = int(key)
        dims = {d: codes[k][(i // stride[k]) % size[k]] for k, d in enumerate(ids)}
        yield i, dims, v, _status(doc, i)


def header(text: str) -> dict:
    """Dataset-level metadata: label, update time, dimension ids and sizes, geo labels."""
    doc = json.loads(text)
    geo = doc["dimension"].get("geo", {}).get("category", {}).get("label", {})
    return {"label": doc.get("label"), "updated": doc.get("updated"),
            "id": doc["id"], "size": doc["size"], "geo_labels": geo}