"""Rule C16 (cleaning) and the figure bridge of Doc 1 section 11.1."""
from riskradar.doc_text import captions, clean, sheet_ids


def test_clean_maps_glyphs_and_ligatures():
    assert clean("EIOPA StaƟsƟcs, wriƩen aŌer the proﬁle 𝑅") == "EIOPA Statistics, written after the profile R"


def test_clean_keeps_split_words_and_trims_spaces():
    assert clean("ene rgy   prices  \nnext") == "ene rgy prices\nnext"      # split words are not guessed (C16)


def test_two_captions_on_one_line():
    assert list(captions("HICP main components (annual, in %) Figure 1.2: Unemployment rates")) == [
        ("Figure", "1.2", "Unemployment rates")]
    assert list(captions("Figure 1.1: HICP (in %) Figure 1.2: Unemployment rates")) == [
        ("Figure", "1.1", "HICP (in %)"), ("Figure", "1.2", "Unemployment rates")]


def test_caption_without_colon_and_digit_start():
    assert list(captions("Figure 4.1 Breakdown of total assets (in bn EUR)")) == [
        ("Figure", "4.1", "Breakdown of total assets (in bn EUR)")]
    assert list(captions("Figure 1.5: Swap curve (in %) Figure 1.6: 10y government bond yields (in %)")) == [
        ("Figure", "1.5", "Swap curve (in %)"), ("Figure", "1.6", "10y government bond yields (in %)")]


def test_references_and_footnotes_are_not_captions():
    assert list(captions("For Figure 4.4: The weighting is based on total assets")) == []
    assert list(captions("yields have climbed (Figure 1.6). Despite this")) == []
    assert list(captions("as shown in Figure 4.2 below")) == []


def test_sheet_ids():
    assert sheet_ids("5.12 & 5.13") == [("Figure", "5.12"), ("Figure", "5.13")]
    assert sheet_ids("Table 3.2") == [("Table", "3.2")]
    assert sheet_ids("1.3.") == [("Figure", "1.3")]
    assert sheet_ids("5.4 ") == [("Figure", "5.4")]