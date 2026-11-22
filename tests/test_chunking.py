from riskradar.chunking import chunk_id, chunk_page, content_kind

SENT = "Insurers face higher natural catastrophe losses. "          # 49 characters


def test_short_and_empty_pages_yield_nothing():
    assert list(chunk_page("")) == []
    assert list(chunk_page(None)) == []
    assert list(chunk_page("Page 3")) == []


def test_one_chunk_when_the_page_fits():
    text = SENT * 10                                               # 490 characters
    chunks = list(chunk_page(text))
    assert len(chunks) == 1 and chunks[0][1:3] == (0, len(text))


def test_chunks_are_exact_substrings_within_size_and_cover_the_page():
    text = SENT * 100                                              # 4,900 characters
    chunks = list(chunk_page(text, size=1200, overlap=200))
    assert len(chunks) > 3
    for n, start, end, body in chunks:
        assert body == text[start:end]
        assert 0 < len(body) <= 1200
    assert chunks[0][1] == 0 and chunks[-1][2] == len(text)
    for (_, s1, e1, _), (_, s2, e2, _) in zip(chunks, chunks[1:]):
        assert s2 < e1, "consecutive chunks must overlap"
        assert e1 - s2 <= 200, "overlap is at most 200 characters"


def test_cuts_at_sentence_ends_and_never_inside_a_word():
    text = SENT * 100
    for _, start, end, body in chunk_page(text):
        assert end == len(text) or body.endswith(". ")
        assert start == 0 or text[start - 1].isspace()


def test_chunk_id_format():
    assert chunk_id("eiopa_fsr_june_2026", 7, 3) == "eiopa_fsr_june_2026|p007|c03"

def test_content_kind():
    assert content_kind("2.1 MARKET SHARE ..........25\n2.2 LIQUIDITY ..........29\n2.3 SOLVENCY .........38") == "toc"
    assert content_kind("FINANCIAL STABILITY REPORT\n45\nFigure 4.8 Asset allocation by EEA Member State and type\n"
                        "Source: EIOPA quarterly reporting templates (QRTs)\nBonds\nEquity") == "little_text"
    prose = "The solvency positions of EEA reinsurers have continued to improve in 2025.\n" * 3
    assert content_kind(prose) == "text"