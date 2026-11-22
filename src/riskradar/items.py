"""dim_item rules (Doc 1 C3-C5), pure Python so they are unit-tested in CI.

Input: one dict per template item with template, item_code, item_name, business_line, never_populated.
Rules, applied per (template, business_line) in item-code order:
  heading    = an item that never carries a value AND whose code ends in '01' (R0001 Assets, R0101 Premiums written)
  section    = the nearest heading above; a section ends after its closing line ('Net' or 'Total ...')
  parent     = for a name that repeats inside one section (Best Estimate, Risk margin), the nearest line
               above whose name is unique in that section
  item_label = section - parent - name, so every label is unique within template + business line
Items that never carry a value but are no heading (Goodwill, Deferred acquisition costs) keep has_data = False.
"""
from collections import Counter


def _closes_section(name: str) -> bool:
    n = name.strip().lower()
    return n == "net" or n.startswith("total")


def build_items(rows: list[dict]) -> list[dict]:
    out = []
    groups = {}
    for r in rows:
        groups.setdefault((r["template"], r.get("business_line")), []).append(r)
    for (template, line), items in groups.items():
        items = sorted(items, key=lambda r: r["item_code"])
        section, sections = None, []
        for r in items:
            heading = r["never_populated"] and r["item_code"].endswith("01")
            if heading:
                section = r["item_name"]
                sections.append(None)
                continue
            sections.append(section)
            if _closes_section(r["item_name"]):
                section = None
        counts = Counter((s, r["item_name"]) for s, r in zip(sections, items))
        last_unique = {}
        for s, r in zip(sections, items):
            heading = r["never_populated"] and r["item_code"].endswith("01")
            repeated = counts[(s, r["item_name"])] > 1 and not heading
            parent = last_unique.get(s) if repeated else None
            if not repeated and not heading:
                last_unique[s] = r["item_name"]
            label = " – ".join(p for p in (s, parent, r["item_name"]) if p) if not heading else r["item_name"]
            out.append({
                "item_key": f"{template}|{r['item_code']}", "template": template, "item_code": r["item_code"],
                "item_name": r["item_name"], "section": s, "parent_item": parent, "item_label": label,
                "business_line": line, "is_header": heading, "has_data": not r["never_populated"],
            })
    return out