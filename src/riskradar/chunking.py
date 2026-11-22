"""Page-level chunking for the GenAI layer (Doc 1 section 11). Pure Python, no Spark, unit-tested in CI.

A chunk never crosses a page, so every chunk (and later every extracted theme) cites exactly one page.
Chunks are at most `size` characters and overlap by about `overlap` characters. Cuts prefer a sentence
end, then a line break, then a space, so words are never split. Every chunk is an exact substring of the
page text: chunk == text[start:end]. That makes the later evidence check ("quote found verbatim") reliable.
"""
import hashlib
import re

SIZE, OVERLAP, MIN_CHARS = 1200, 200, 50
_SENTENCE_END = re.compile(r"[.!?:;][\"')\]]?\s")
_LEADER = re.compile(r"\.{5,}")                                         # "2.1 MARKET SHARE ........ 25"
_CAPTION_LINE = re.compile(r"^\s*(Figure|Table|Source|Sources|Note|Notes)\b", re.IGNORECASE)
PROSE_LINE, MIN_PROSE = 40, 200


def _cut(text: str, start: int, size: int) -> int:
    """End position (exclusive) of the chunk that starts at `start`."""
    hard = start + size
    if hard >= len(text):
        return len(text)
    floor = start + int(size * 0.6)                          # never cut in the first 60 % of a chunk
    window = text[floor:hard]
    ends = [m.end() for m in _SENTENCE_END.finditer(window)]
    if ends:
        return floor + ends[-1]
    for sep in ("\n", " "):
        i = window.rfind(sep)
        if i >= 0:
            return floor + i + 1
    return hard                                              # one 700+ character "word": cut hard


def _next_start(text: str, end: int, overlap: int) -> int:
    """Start of the next chunk: `overlap` characters back, moved forward to the start of a word."""
    s = max(end - overlap, 0)
    while 0 < s < end and not text[s - 1].isspace():
        s += 1
    return s if s < end else end


def chunk_page(text: str, size: int = SIZE, overlap: int = OVERLAP, min_chars: int = MIN_CHARS):
    """Yield (chunk_no, start, end, chunk_text) for one page. Pages under `min_chars` yield nothing."""
    if text is None or len(text.strip()) < min_chars:
        return
    start, n = 0, 0
    while start < len(text):
        while start < len(text) and text[start].isspace():  # chunks never start with whitespace
            start += 1
        if start >= len(text):
            break
        end = _cut(text, start, size)
        n += 1
        yield n, start, end, text[start:end]
        if end >= len(text):
            break
        start = _next_start(text, end, overlap)


def content_kind(text: str) -> str:
    """'toc' (dot leaders of a table of contents), 'little_text' (under 200 characters of prose lines,
    e.g. a page of charts with captions and source notes) or 'text'. Only 'text' goes to the LLM and to search."""
    if len(_LEADER.findall(text or "")) >= 3:
        return "toc"
    prose = [ln for ln in (text or "").splitlines()
             if len(ln.strip()) >= PROSE_LINE and not _CAPTION_LINE.match(ln)]
    return "text" if sum(len(ln.strip()) for ln in prose) >= MIN_PROSE else "little_text"


def chunk_id(doc_id: str, page: int, chunk_no: int) -> str:
    return f"{doc_id}|p{page:03d}|c{chunk_no:02d}"


def sha(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()