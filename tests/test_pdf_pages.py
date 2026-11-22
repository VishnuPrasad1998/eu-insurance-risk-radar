"""Page extraction contract: one tuple per page, 1-based numbers, '' (not None) for pages without text."""
import io

from pypdf import PdfWriter

from riskradar.pdf_pages import pages, pdf_info


def blank_pdf(n: int) -> bytes:
    w = PdfWriter()
    for _ in range(n):
        w.add_blank_page(width=595, height=842)        # A4 in points
    w.add_metadata({"/Title": "FINANCIAL STABILITY REPORT"})
    buf = io.BytesIO()
    w.write(buf)
    return buf.getvalue()


def test_page_numbers_and_empty_text():
    assert list(pages(blank_pdf(3))) == [(1, 3, ""), (2, 3, ""), (3, 3, "")]


def test_info():
    assert pdf_info(blank_pdf(2)) == (2, "FINANCIAL STABILITY REPORT")