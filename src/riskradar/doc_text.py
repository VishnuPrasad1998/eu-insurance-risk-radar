"""Text helpers for the PDF documents (Doc 1 rules C16, C17 bridge). Pure Python, no Spark."""
import re
import unicodedata

# Glyphs some PDF fonts emit instead of letter pairs (seen in the SQ note: 'raƟo', 'wriƩen', 'aŌer').
# Unicode NFKC afterwards resolves the real ligatures (ﬁ ﬂ ﬃ ﬀ ﬄ) and math italics (𝑅 -> R).
GLYPHS = {"\u019f": "ti", "\u01a9": "tt", "\u014c": "ft", "\uf07d": "-"}   # Ɵ Ʃ Ō, private-use bullet

CAPTION = re.compile(
    r"(?<!For )(?<!for )\b(Figure|Table)\s+(\d+\.\d+)\s*:?\s+(?=[A-Z])"     # 'Figure 4.1 Breakdown' or 'Figure 1.1: HICP'
    r"(.*?)(?=\s*\b(?:Figure|Table)\s+\d+\.\d+\s*:?\s+[A-Z]|\n|$)")          # stop at the next caption or line end


def clean(text: str) -> str:
    """Raw pypdf text -> cleaned text. Only safe, reversible-in-meaning fixes; split words stay (C16)."""
    for bad, good in GLYPHS.items():
        text = text.replace(bad, good)
    text = unicodedata.normalize("NFKC", text)
    text = re.sub(r"[ \t]+\n", "\n", text)            # trailing spaces at line ends
    return re.sub(r"[ \t]{2,}", " ", text).strip()


def captions(text: str):
    """Yield (kind, figure_id, caption) for every caption on a page."""
    for m in CAPTION.finditer(text):
        yield m.group(1), m.group(2), m.group(3).strip()


def sheet_ids(sheet: str) -> list[tuple[str, str]]:
    """XLSB sheet name -> [(kind, figure_id)]: '5.12 & 5.13' -> two figures, 'Table 3.2' -> a table, '1.3.' -> 1.3."""
    name = sheet.strip()
    kind = "Table" if name.lower().startswith("table") else "Figure"
    name = re.sub(r"^table\s*", "", name, flags=re.I)
    return [(kind, part.strip().rstrip(".")) for part in name.split("&") if part.strip()]