"""Regression tests for the three independently diagnosed source/evidence defects."""
from pathlib import Path
from types import SimpleNamespace

from core.documents.native_recovery import recover_native
from core.documents.ocr_options import OcrOptions
from core.documents.page_extraction import ocr_reason
from core.documents.quality import score_text_quality, unmapped_glyph_ratio
from core.events.extraction.page_analysis import resolve_page_year_month
from core.events.extraction.page_evidence import analyze_page


def test_unmapped_native_font_without_zero_padding_routes_to_ocr():
    raw = "(cid:23)(cid:42)(cid:107)" * 80
    assert unmapped_glyph_ratio(raw) == 1
    assert score_text_quality(raw)["score"] == 0
    assert ocr_reason(None, raw, {}, OcrOptions(enabled=True), .72) == "unmapped_pdf_glyphs"
    # An alternate decoder must not conceal a dominant bad-font signal.
    layout = {"words": []}
    candidate = SimpleNamespace(get_text=lambda *a, **k: "supposedly printable " * 100)
    assert recover_native(None, candidate, raw, layout, .72) == (raw, layout)
    native = "Giorno timbrature 01 LU 08:00 14:00 " * 100
    assert score_text_quality(native)["score"] > .72


def layout(header):
    rows = [header,
            [("21 MA", 5, 28), ("13:17", 41, 58), ("20:08", 64, 82),
             ("06:30", 296, 310), ("13:30", 340, 357)],
            [("22 ME", 5, 28), ("19:46", 41, 58), ("24:00", 64, 82),
             ("04:14", 296, 310), ("20:00", 340, 357)]]
    words, lines = [], []
    for i, row in enumerate(rows):
        ids = []
        for value, x0, x1 in row:
            ids.append(len(words))
            words.append(dict(word_index=len(words), text=value, x0=x0, x1=x1,
                              y0=i*20, y1=i*20+10, line_id=f"p1_l{i+1}"))
        lines.append(dict(line_id=f"p1_l{i+1}", text=" ".join(v for v, _, _ in row),
                          word_indices=ids, x0=0, y0=i*20, x1=700, y1=i*20+10))
    return dict(page_no=1, width=700, height=800, words=words, lines=lines)


def test_centered_single_punch_region_preserves_clock_evidence_not_guessed_direction():
    header = [("Giorno", 5, 29), ("Timbrature", 143, 182), ("Tot.", 293, 307),
              ("Orario", 346, 368), ("di", 370, 377), ("lavoro", 380, 402),
              ("Ind.", 435, 449), ("Assenze", 572, 603), ("e", 605, 610)]
    data = layout(header)
    text = "\n".join(l["text"] for l in data["lines"])
    evidence = analyze_page(data, text)
    assert [x["time"] for x in evidence["punches"]] == ["13:17", "20:08", "19:46", "24:00"]
    assert all(x["direction"] is None for x in evidence["punches"])
    # The unlabelled right boundary cannot prove these clocks are punches.
    header[2] = ("Nota", 293, 307)
    data = layout(header)
    evidence = analyze_page(data, "\n".join(l["text"] for l in data["lines"]))
    assert not evidence["punches"]


def test_explicit_monthly_footer_not_greedy_last_letter():
    text = ("Elenco timbrature 19/03/24 23:29\n26 mercoledì E 20:28\n"
            "27 giovedì U 07:00\nTotali mensili nel mese di : maggio 2021\n"
            "Anno corrente 36.15")
    assert resolve_page_year_month(page_text=text, source_path=Path("source.pdf")) == (2021, 5, "text")

