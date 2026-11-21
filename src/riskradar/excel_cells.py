"""Cell dump for spreadsheet-like files: bytes in, one tuple per non-empty cell out.

Pure Python (no Spark), so it can be tested on a laptop.
Supported: .xlsx (openpyxl), .xlsb (pyxlsb), .csv, and .zip archives that contain any of these.
"""
import csv
import datetime as dt
import fnmatch
import hashlib
import io
import zipfile

from openpyxl import load_workbook
from pyxlsb import open_workbook

TABULAR = (".xlsx", ".xlsb", ".csv")


def _text(v) -> str:
    """Cell value -> string, the same way for every format (bronze keeps everything as STRING)."""
    if isinstance(v, (dt.datetime, dt.date, dt.time)):
        return v.isoformat()
    if isinstance(v, float) and v.is_integer():
        return str(int(v))                      # 2024.0 -> "2024"
    return str(v)


def cells_xlsx(data: bytes):
    """Yield (sheet, row, col, value, value_type) for an .xlsx workbook."""
    wb = load_workbook(io.BytesIO(data), read_only=True, data_only=True)   # data_only: cached values, not formulas
    try:
        for ws in wb.worksheets:
            for r, row in enumerate(ws.iter_rows(values_only=True), start=1):
                for c, v in enumerate(row, start=1):
                    if v is not None and v != "":
                        yield ws.title, r, c, _text(v), type(v).__name__
    finally:
        wb.close()


def cells_xlsb(data: bytes):
    """Yield (sheet, row, col, value, value_type) for an .xlsb workbook (pyxlsb is 0-based)."""
    with open_workbook(io.BytesIO(data)) as wb:
        for name in wb.sheets:
            with wb.get_sheet(name) as ws:
                for row in ws.rows():
                    for cell in row:
                        if cell.v is not None and cell.v != "":
                            yield name, cell.r + 1, cell.c + 1, _text(cell.v), type(cell.v).__name__


def cells_csv(data: bytes, encoding: str = "utf-8-sig"):
    """Yield ("csv", row, col, value, "str"); utf-8-sig removes a byte-order mark if present."""
    text = data.decode(encoding, errors="replace")
    for r, row in enumerate(csv.reader(io.StringIO(text)), start=1):
        for c, v in enumerate(row, start=1):
            if v != "":
                yield "csv", r, c, v, "str"


def _members(z: zipfile.ZipFile, member_glob: str) -> list[str]:
    return sorted(m for m in z.namelist()
                  if fnmatch.fnmatch(m, member_glob) and m.lower().endswith(TABULAR))


def dump(name: str, data: bytes, member_glob: str = "*"):
    """Yield (member, sheet, row, col, value, value_type). member is None for a plain file."""
    low = name.lower()
    if low.endswith(".zip"):
        with zipfile.ZipFile(io.BytesIO(data)) as z:
            for m in _members(z, member_glob):
                for _, *cell in dump(m, z.read(m)):
                    yield (m, *cell)
        return
    if low.endswith(".xlsx"):
        cells = cells_xlsx(data)
    elif low.endswith(".xlsb"):
        cells = cells_xlsb(data)
    elif low.endswith(".csv"):
        cells = cells_csv(data)
    else:
        return
    for cell in cells:
        yield (None, *cell)


def content_sha256(name: str, data: bytes, member_glob: str = "*") -> str:
    """Fingerprint of the content we dump.

    Plain file: sha256 of its bytes. Zip: sha256 over the names and bytes of the members we use,
    so a server that rebuilds the same zip (new timestamps, other compression) gives the same hash.
    """
    if not name.lower().endswith(".zip"):
        return hashlib.sha256(data).hexdigest()
    h = hashlib.sha256()
    with zipfile.ZipFile(io.BytesIO(data)) as z:
        for m in _members(z, member_glob):
            h.update(m.encode("utf-8"))
            h.update(z.read(m))
    return h.hexdigest()