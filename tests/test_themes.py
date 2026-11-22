import json

from riskradar.themes import build_prompt, evidence_in_chunk, response_format, validate

THEMES = [{"theme_key": "natcat_climate", "theme_label": "Natural catastrophes & climate", "description": "Floods"},
          {"theme_key": "interest_rates", "theme_label": "Interest rates", "description": "Yield curve"}]
KEYS = {"natcat_climate", "interest_rates"}
COUNTRIES = {"DE", "IT", "EEA"}
CHUNK = "Losses from floods in Germany\nand Italy rose sharply in 2025. Interest rates remained stable."


def answer(*items):
    return json.dumps({"themes": list(items)})


def test_prompt_lists_every_theme_key():
    p = build_prompt(THEMES)
    assert "- natcat_climate:" in p and "- interest_rates:" in p and p.endswith("PASSAGE:\n")


def test_response_format_is_strict_json_schema_with_enums():
    rf = json.loads(response_format(sorted(KEYS)))
    item = rf["json_schema"]["schema"]["properties"]["themes"]["items"]
    assert rf["type"] == "json_schema" and rf["json_schema"]["strict"] is True
    assert item["properties"]["theme_key"]["enum"] == ["interest_rates", "natcat_climate"]


def test_evidence_matches_across_line_breaks_but_not_paraphrase():
    assert evidence_in_chunk("Germany and Italy rose sharply", CHUNK)
    assert not evidence_in_chunk("Germany and Italy increased sharply", CHUNK)
    assert not evidence_in_chunk("", CHUNK)


def test_valid_answer_gives_one_row_per_country():
    rows, reasons = validate(answer({"theme_key": "natcat_climate", "severity": "high",
                                     "evidence": "Losses from floods in Germany and Italy rose sharply in 2025.",
                                     "countries": ["DE", "it"]}), CHUNK, KEYS, COUNTRIES)
    assert reasons == [] and [r["country_key"] for r in rows] == ["DE", "IT"]


def test_no_country_means_eea_and_unknown_country_is_reported():
    rows, reasons = validate(answer({"theme_key": "interest_rates", "severity": "low",
                                     "evidence": "Interest rates remained stable.", "countries": ["XX"]}),
                             CHUNK, KEYS, COUNTRIES)
    assert [r["country_key"] for r in rows] == ["EEA"] and reasons == ["unknown_country:interest_rates:XX"]


def test_rejections():
    bad = answer({"theme_key": "cyber_ai", "severity": "high", "evidence": "x", "countries": []},
                 {"theme_key": "natcat_climate", "severity": "extreme", "evidence": "Losses from floods", "countries": []},
                 {"theme_key": "interest_rates", "severity": "low", "evidence": "Rates fell.", "countries": []})
    rows, reasons = validate(bad, CHUNK, KEYS, COUNTRIES)
    assert rows == [] and reasons == ["unknown_theme:cyber_ai", "bad_severity:natcat_climate",
                                      "evidence_not_in_chunk:interest_rates"]
    assert validate(None, CHUNK, KEYS, COUNTRIES) == ([], ["empty_response"])
    assert validate("{not json", CHUNK, KEYS, COUNTRIES) == ([], ["invalid_json"])


def test_duplicate_theme_is_dropped_and_empty_list_is_valid():
    ev = "Interest rates remained stable."
    one = {"theme_key": "interest_rates", "severity": "low", "evidence": ev, "countries": []}
    rows, reasons = validate(answer(one, one), CHUNK, KEYS, COUNTRIES)
    assert len(rows) == 1 and reasons == ["duplicate_theme:interest_rates"]
    assert validate(answer(), CHUNK, KEYS, COUNTRIES) == ([], [])