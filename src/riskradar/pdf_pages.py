"""Page-level text extraction for PDFs: bytes in, one tuple per page out.

Pure Python (no Spark). Text is kept exactly as pypdf returns it; cleaning happens in silver.
"""
import io

from pypdf import PdfReader


def pdf_info(data: bytes) -> tuple[int, str | None]:
    """Return (page_count, document title or None)."""
    reader = PdfReader(io.BytesIO(data))
    title = reader.metadata.title if reader.metadata else None
    return len(reader.pages), title


def pages(data: bytes):
    """Yield (page_num, page_count, text) - page_num starts at 1, text is '' for image-only pages."""
    reader = PdfReader(io.BytesIO(data))
    n = len(reader.pages)
    for i, page in enumerate(reader.pages, start=1):
        yield i, n, page.extract_text() or ""