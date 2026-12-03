from types import SimpleNamespace
from core.events.extraction.page_evidence import analyze_page, validate_page

def page():
    words = []
    lines = []
    for row, tokens in enumerate([("01 LU", "E", "07:30", "U", "14:00"),
                                  ("02 MA", "E", "07:31", "U", "14:01")]):
        indices = []
        for i, text in enumerate(tokens):
            index = len(words)
            indices.append(index)
            words.append(dict(word_index=index, text=text, x0=i*50, y0=row*20,
                              x1=i*50+40, y1=row*20+10))
        lines.append(dict(line_id=f"p1_l{row+1}", text=" ".join(tokens),
                          word_indices=indices, x0=0, y0=row*20, x1=250, y1=row*20+10))
    return dict(words=words, lines=lines)

def test_ignored_attendance_needs_review():
    evidence = analyze_page(page(), "cartellino", False)
    quality = validate_page(evidence, [], [], "skipped_non_event")
    assert quality["quality_state"] == "UNRECOGNIZED"
    assert quality["candidate_punches"] == 4
    assert quality["review_required"]

def test_partial_coverage_requires_source_anchor():
    evidence = analyze_page(page(), "cartellino", False)
    rows = [SimpleNamespace(line=SimpleNamespace(line_id="p1_l1"))]
    events = [dict(source_line_id="p1_l1", source_event_ref="doc#p1:line=p1_l1:w2",
                   event_kind="E", event_time_hhmm="07:30", event_ts="2025-01-01 07:30:00")]
    result = validate_page(evidence, rows, events, "parsed")
    assert result["quality_state"] == "PARTIAL"
    assert result["punch_coverage"] == .25
    assert result["unmatched_punches"] == 3

def test_administrative_document_and_unreadable_page():
    text = "messa in mora " + "testo amministrativo " * 20
    evidence = analyze_page({}, text)
    assert validate_page(evidence, [], [], "skipped_non_event")["quality_state"] == "NON_ATTENDANCE"
    evidence = analyze_page({}, text, True)
    assert validate_page(evidence, [], [], "skipped_non_event", True)["quality_state"] == "EXTRACTION_ERROR"
    evidence = analyze_page({}, "")
    assert validate_page(evidence, [], [], "skipped_non_event")["review_required"]


def test_daily_row_with_weekday_joined_to_shift_code():
    raw = "17 Lu!B15! 8,00 15,12 ! 7,12! 7,12! 7,12! ! !"
    line = dict(line_id="p1_l27", text=raw, x0=11.6, y0=301.395, x1=437.552, y1=312.195)
    evidence = analyze_page(dict(lines=[line]), raw)
    assert [row["line_id"] for row in evidence["rows"]] == ["p1_l27"]
    assert evidence["punches"] == []
