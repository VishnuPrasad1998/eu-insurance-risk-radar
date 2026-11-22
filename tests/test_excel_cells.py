"""Cell dump (bronze) and rule C17: a reader must never return zero cells for a non-empty workbook.

Fixtures are built in memory, so no data file is ever committed (.gitignore blocks *.xlsx / *.zip).
"""
import datetime as dt
import io
import zipfile

import pytest
from openpyxl import Workbook

from riskradar.excel_cells import _text, content_sha256, dump


def xlsx_bytes() -> bytes:
    wb = Workbook()
    ws = wb.active
    ws.title = "RFR_spot_no_VA"
    ws["B2"], ws["C2"] = "Main menu", "Euro"
    ws["B11"], ws["C11"] = 1, 0.03138
    ws["D11"] = None                                        # empty cells are not dumped
    wb.create_sheet("Empty")
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def zip_bytes(members: dict) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as z:
        for name, data in members.items():
            z.writestr(name, data)
    return buf.getvalue()


def test_xlsx_cells_have_1_based_addresses():
    cells = list(dump("x.xlsx", xlsx_bytes()))
    assert ("RFR_spot_no_VA", 2, 2, "Main menu") in [(s, r, c, v) for _, s, r, c, v, _ in cells]
    assert ("RFR_spot_no_VA", 11, 3, "0.03138") in [(s, r, c, v) for _, s, r, c, v, _ in cells]
    assert all(m is None for m, *_ in cells)


def test_non_empty_workbook_never_yields_zero_cells():          # Doc 1 C17 test
    assert len(list(dump("x.xlsx", xlsx_bytes()))) == 4


def test_text_normalisation():
    assert _text(2024.0) == "2024"
    assert _text(0.5) == "0.5"
    assert _text(dt.datetime(2026, 10, 31)) == "2026-10-31T00:00:00"


def test_csv_inside_zip_strips_bom_and_member_glob_filters():
    z = zip_bytes({"data/sdg.csv": "\ufeffcode,obs_value\n13_40,7446\n".encode("utf-8"),
                   "data/readme.txt": b"ignored", "data/other.csv": b"a\n1\n"})
    cells = list(dump("x.zip", z, member_glob="*sdg.csv"))
    assert {(m, r, c, v) for m, _, r, c, v, _ in cells} == {
        ("data/sdg.csv", 1, 1, "code"), ("data/sdg.csv", 1, 2, "obs_value"),
        ("data/sdg.csv", 2, 1, "13_40"), ("data/sdg.csv", 2, 2, "7446")}


def test_content_hash_ignores_zip_container_differences():
    a = zip_bytes({"t.csv": b"a,b\n1,2\n"})
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_STORED) as z:   # same content, other compression
        z.writestr("t.csv", b"a,b\n1,2\n")
    assert a != buf.getvalue()
    assert content_sha256("x.zip", a) == content_sha256("x.zip", buf.getvalue())


@pytest.mark.parametrize("name", ["x.pdf", "x.json"])
def test_unsupported_files_yield_nothing(name):
    assert list(dump(name, b"anything")) == []