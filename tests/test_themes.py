import json

from riskradar.themes import build_prompt, consensus, evidence_in_chunk, response_format, to_page_rows, validate

THEMES = [{"theme_key": "natcat_climate", "theme_label": "Natural catastrophes & climate", "description": "Floods"},
          {"theme_key": "interest_rates", "theme_label": "Interest rates", "description": "Yield curve"}]
KEYS = {"natcat_climate", "interest_rates"}
COUNTRIES = {"DE", "IT", "UK", "EL", "EEA"}
NAT = "Losses from floods in Germany and Italy rose sharply in 2025."
RATES = "Interest rates remained stable across most European markets."
CHUNK = "Losses from floods in Germany\nand Italy rose sharply in 2025. " + RATES


def answer(*items):
    return json.dumps({"themes": list(items)})


def item(key, sev, ev, countries=()):
    return {"theme_key": key, "severity": sev, "evidence": ev, "countries": list(countries)}


def test_prompt_lists_every_theme_key_and_the_evidence_limits():
    p = build_prompt(THEMES)
    assert "- natcat_climate:" in p and "- interest_rates:" in p and p.endswith("PASSAGE:\n")
    assert "between 40 and 300 characters" in p


def test_response_format_is_strict_json_schema_with_enums():
    rf = json.loads(response_format(sorted(KEYS)))
    it = rf["json_schema"]["schema"]["properties"]["themes"]["items"]
    assert rf["type"] == "json_schema" and rf["json_schema"]["strict"] is True
    assert it["properties"]["theme_key"]["enum"] == ["interest_rates", "natcat_climate"]


def test_evidence_matches_across_line_breaks_but_not_paraphrase():
    assert evidence_in_chunk("Germany and Italy rose sharply", CHUNK)
    assert not evidence_in_chunk("Germany and Italy increased sharply", CHUNK)
    assert not evidence_in_chunk("", CHUNK)


def test_valid_answer_gives_one_row_per_country_with_aliases():
    rows, reasons = validate(answer(item("natcat_climate", "high", NAT, ["DE", "it", "GB", "GR"])),
                             CHUNK, KEYS, COUNTRIES)
    assert reasons == [] and [r["country_key"] for r in rows] == ["DE", "EL", "IT", "UK"]


def test_no_country_means_eea_and_unknown_country_is_reported():
    rows, reasons = validate(answer(item("interest_rates", "low", RATES, ["XX"])), CHUNK, KEYS, COUNTRIES)
    assert [r["country_key"] for r in rows] == ["EEA"] and reasons == ["unknown_country:interest_rates:XX"]


def test_rejections():
    bad = answer(item("cyber_ai", "high", NAT), item("natcat_climate", "extreme", NAT),
                 item("interest_rates", "low", "Interest rates fell sharply in all of the markets."))
    rows, reasons = validate(bad, CHUNK, KEYS, COUNTRIES)
    assert rows == [] and reasons == ["unknown_theme:cyber_ai", "bad_severity:natcat_climate",
                                      "evidence_not_in_chunk:interest_rates"]
    assert validate(answer(item("natcat_climate", "high", "floods in Germany")), CHUNK, KEYS, COUNTRIES) \
        == ([], ["evidence_too_short:natcat_climate"])
    assert validate(None, CHUNK, KEYS, COUNTRIES) == ([], ["empty_response"])
    assert validate("{not json", CHUNK, KEYS, COUNTRIES) == ([], ["invalid_json"])


def test_duplicate_theme_is_dropped_and_empty_list_is_valid():
    one = item("interest_rates", "low", RATES)
    rows, reasons = validate(answer(one, one), CHUNK, KEYS, COUNTRIES)
    assert len(rows) == 1 and reasons == ["duplicate_theme:interest_rates"]
    assert validate(answer(), CHUNK, KEYS, COUNTRIES) == ([], [])


def rows_of(*items_):
    return validate(answer(*items_), CHUNK, KEYS, COUNTRIES)[0]


def test_consensus_keeps_themes_two_models_agree_on():
    per_model = {"a": rows_of(item("natcat_climate", "high", NAT, ["DE"]), item("interest_rates", "low", RATES)),
                 "b": rows_of(item("natcat_climate", "medium", NAT, ["DE", "IT"])),
                 "c": rows_of(item("natcat_climate", "high", NAT))}
    out = consensus(per_model, priority=["b", "a", "c"])
    assert [(r["theme_key"], r["country_key"], r["severity"], r["votes"]) for r in out] == \
        [("natcat_climate", "DE", "high", 3)]                         # rates: 1 vote; IT: named by 1 model
    assert out[0]["models"] == "b,a,c"


def test_consensus_tie_uses_the_priority_model():
    per_model = {"a": rows_of(item("natcat_climate", "high", NAT)), "b": rows_of(item("natcat_climate", "low", NAT))}
    assert consensus(per_model, priority=["b", "a"])[0]["severity"] == "low"
    assert consensus(per_model, priority=["a", "b"])[0]["severity"] == "high"


def test_page_rows_merge_overlapping_chunks():
    base = {"doc_id": "d", "page_no": 7, "theme_key": "natcat_climate", "country_key": "EEA", "evidence": NAT,
            "models": "a,b"}
    out = to_page_rows([{**base, "chunk_id": "d|p007|c01", "severity": "medium", "votes": 2},
                        {**base, "chunk_id": "d|p007|c02", "severity": "high", "votes": 2}])
    assert len(out) == 1 and out[0]["chunk_id"] == "d|p007|c02" and out[0]["n_chunks"] == 2
    assert out[0]["severity_rank"] == 3