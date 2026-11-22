"""dim_item rules (Doc 1 C3-C5): headings, sections, parents and unique labels."""
from riskradar.items import build_items


def item(template, code, name, line=None, empty=False):
    return dict(template=template, item_code=code, item_name=name, business_line=line, never_populated=empty)


def by_code(items):
    return {i["item_code"]: i for i in items}


def test_balance_sheet_sections_and_repeated_names():
    rows = [item("S.02.01", "R0001", "Assets", empty=True), item("S.02.01", "R0010", "Goodwill", empty=True),
            item("S.02.01", "R0190", "Derivatives"), item("S.02.01", "R0500", "Total assets"),
            item("S.02.01", "R0501", "Liabilities", empty=True),
            item("S.02.01", "R0520", "Technical provisions – non-life (excluding health)"),
            item("S.02.01", "R0540", "Best Estimate"), item("S.02.01", "R0560", "Technical provisions - health"),
            item("S.02.01", "R0580", "Best Estimate"), item("S.02.01", "R0790", "Derivatives"),
            item("S.02.01", "R0900", "Total liabilities"), item("S.02.01", "R1000", "Excess of assets over liabilities")]
    i = by_code(build_items(rows))
    assert i["R0001"]["is_header"] and not i["R0001"]["has_data"]
    assert not i["R0010"]["is_header"] and not i["R0010"]["has_data"]          # never populated, but no heading
    assert i["R0190"]["item_label"] == "Assets – Derivatives"
    assert i["R0790"]["item_label"] == "Liabilities – Derivatives"
    assert i["R0540"]["item_label"] == "Liabilities – Technical provisions – non-life (excluding health) – Best Estimate"
    assert i["R0580"]["parent_item"] == "Technical provisions - health"
    assert i["R1000"]["section"] is None                                      # 'Total liabilities' closed the section


def test_ytd_template_sections_per_business_line():
    rows = [item("S.05.01", "R0101", "Premiums written", "Non-Life", True), item("S.05.01", "R0200", "Net", "Non-Life"),
            item("S.05.01", "R0201", "Premiums earned", "Non-Life", True), item("S.05.01", "R0300", "Net", "Non-Life"),
            item("S.05.01", "R0550", "Expenses incurred", "Non-Life"),
            item("S.05.01", "R1401", "Premiums written", "Life", True), item("S.05.01", "R1500", "Net", "Life")]
    i = by_code(build_items(rows))
    assert i["R0200"]["item_label"] == "Premiums written – Net"
    assert i["R0300"]["item_label"] == "Premiums earned – Net"
    assert i["R0550"]["section"] is None                                      # after 'Net' the block is closed
    assert i["R1500"]["business_line"] == "Life" and i["R1500"]["item_label"] == "Premiums written – Net"


def test_labels_unique_within_template_and_line():
    rows = [item("S.23.01", "R0620", "Ratio of Eligible own funds to SCR"),
            item("S.23.01", "R0620_P10", "Ratio of Eligible own funds to SCR (P10)")]
    items = build_items(rows)
    assert len({(i["template"], i["business_line"], i["item_label"]) for i in items}) == len(items)
    assert all(i["item_key"].startswith("S.23.01|") for i in items)