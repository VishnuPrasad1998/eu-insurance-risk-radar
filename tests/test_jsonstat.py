"""Rule C14: the stride decoder. A tiny cube with the same layout as the Eurostat files."""
import json

from riskradar.jsonstat import decode, header

# freq(1) x geo(3) x time(2): flat index = geo_pos * 2 + time_pos (last dimension changes fastest)
CUBE = {
    "version": "2.0", "class": "dataset", "label": "test cube", "updated": "2026-11-13T23:00:00+0100",
    "id": ["freq", "geo", "time"], "size": [1, 3, 2],
    "dimension": {
        "freq": {"category": {"index": {"A": 0}}},
        "geo": {"category": {"index": {"DE": 0, "EL": 1, "FR": 2}, "label": {"DE": "Germany", "EL": "Greece", "FR": "France"}}},
        "time": {"category": {"index": ["2023", "2024"]}},                       # dense list form is allowed too
    },
    "value": {"1": 83456045, "2": 10400000, "5": 68400000},                       # sparse: 3 of 6 cells filled
    "status": {"2": "p"},
}


def rows():
    return {i: (dims, v, s) for i, dims, v, s in decode(json.dumps(CUBE))}


def test_strides_decode_every_filled_cell():
    r = rows()
    assert set(r) == {1, 2, 5}
    assert r[1][0] == {"freq": "A", "geo": "DE", "time": "2024"}
    assert r[2][0] == {"freq": "A", "geo": "EL", "time": "2023"}
    assert r[5][0] == {"freq": "A", "geo": "FR", "time": "2024"}


def test_values_and_status_flags():
    r = rows()
    assert r[1][1] == 83456045 and r[1][2] is None
    assert r[2][2] == "p"


def test_dense_value_list_skips_nulls():
    cube = dict(CUBE, value=[None, 1.0, None, None, None, 2.0], status="e")      # status as one string for all
    out = list(decode(json.dumps(cube)))
    assert [(i, v, s) for i, _, v, s in out] == [(1, 1.0, "e"), (5, 2.0, "e")]


def test_header():
    h = header(json.dumps(CUBE))
    assert h["size"] == [1, 3, 2] and h["geo_labels"]["EL"] == "Greece"