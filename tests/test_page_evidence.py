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
    # D2 requires reliable extraction before administrative prose can be excluded.
    evidence = analyze_page({}, text)
    uncertain = validate_page(evidence, [], [], "skipped_non_event")
    assert uncertain["attendance_relevance"] == "unknown" and uncertain["review_required"]
    evidence = analyze_page({}, text, extraction_meta={"method": "normal", "has_text_layer": True})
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


def justification_page(codes, *, legend=(), punch=None, missing_header=False):
    """Synthetic layout; no employee data or operational PDFs."""
    words, lines = [], []

    def add(tokens):
        y = 20 * len(lines)
        indices = []
        for text, left, right in tokens:
            index = len(words)
            indices.append(index)
            words.append(dict(word_index=index, text=text, x0=left, y0=y,
                              x1=right, y1=y+10))
        lines.append(dict(line_id=f"p1_l{len(lines)+1}", text=" ".join(t[0] for t in tokens),
                          word_indices=indices, x0=min(t[1] for t in tokens),
                          y0=y, x1=max(t[2] for t in tokens), y1=y+10))

    add([("Giorno", 0, 35), ("Timbrature", 60, 120), ("Ore", 230, 250),
         ("lav.", 255, 275),
         ("Note" if missing_header else "Giustificativi", 300, 385)])
    for day, code in enumerate(codes, 1):
        tokens = [(f"{day:02d} LU", 0, 35), ("06.00", 240, 265)]
        if punch and day == 1:
            tokens.append((punch, 100, 145))
        if code:
            tokens.append((f"GG:{code}", 310, 365))
        add(sorted(tokens, key=lambda token: token[1]))
    for description in legend:
        add([(description, 0, 200)])
    layout = dict(page_no=1, words=words, lines=lines)
    return layout, "\n".join(line["text"] for line in lines)


def justification_quality(layout, text, *, omit_last=False, conflicts=(), parser_event=False):
    evidence = analyze_page(layout, text)
    rows = [SimpleNamespace(line=SimpleNamespace(line_id=row["line_id"]),
                            events=(), unresolved_reason=None)
            for row in evidence["rows"]]
    if omit_last:
        rows = rows[:-1]
    if parser_event:
        rows[0].events = (object(),)
    quality = validate_page(evidence, rows, [], "parsed", conflicts=conflicts)
    return evidence, quality


def test_coded_absences_with_empty_punch_region_and_accounting_hours():
    for codes in (["1M101"]*2 + ["3AANT"]*28, ["3AANT"]*31,
                  ["3MATE"]*20 + ["3A100"]*11):
        layout, text = justification_page(codes, legend=["3AANT Interdizione da lavoro"])
        evidence, quality = justification_quality(layout, text)
        assert len(evidence["rows"]) == len(codes)
        assert evidence["absence_rows"] == len(codes)
        assert evidence["punches"] == []
        assert quality["quality_state"] == "EMPTY_VALID"
        assert not quality["review_required"]


def test_unknown_code_needs_an_unambiguous_absence_legend():
    layout, text = justification_page(["9Z999"]*3)
    _, quality = justification_quality(layout, text)
    assert quality["quality_state"] == "UNRECOGNIZED"
    assert "absence_not_proven_for_all_daily_rows" in quality["quality_reasons"]

    layout, text = justification_page(["9Z999"]*3, legend=["9Z999 - Congedo"])
    _, quality = justification_quality(layout, text)
    assert quality["quality_state"] == "EMPTY_VALID"

    layout, text = justification_page(["9Z999"]*3,
                                      legend=["9Z999 - Congedo", "9Z999 - Turno ordinario"])
    _, quality = justification_quality(layout, text)
    assert quality["quality_state"] == "UNRECOGNIZED"


def test_coded_absence_requires_all_rows_and_geometric_support():
    for codes, options in [
        (["3AANT", None, "3AANT"], {}),
        (["3AANT"]*3, {"missing_header": True}),
        (["3AANT"]*3, {"punch": "??"}),
        (["3AANT"]*3, {"punch": "07:30"}),
    ]:
        layout, text = justification_page(codes, **options)
        _, quality = justification_quality(layout, text)
        assert quality["quality_state"] != "EMPTY_VALID"
        assert quality["review_required"]


def test_coded_absence_does_not_override_parser_disagreement_or_rejected_events():
    layout, text = justification_page(["3AANT"]*3)
    for options in ({"omit_last": True}, {"parser_event": True},
                    {"conflicts": ({"line_id": "p1_l2", "candidates": []},)}):
        _, quality = justification_quality(layout, text, **options)
        assert quality["quality_state"] != "EMPTY_VALID"
        assert quality["review_required"]


def test_textual_absences_still_supported():
    text = "01 LU MALATTIA 100%\n02 MA MALATTIA 100%\n03 ME MALATTIA 100%"
    evidence = analyze_page({}, text)
    rows = [SimpleNamespace(line=SimpleNamespace(line_id=None, line_no=row["line_no"]),
                            events=(), unresolved_reason=None)
            for row in evidence["rows"]]
    assert len(rows) == 3
    assert validate_page(evidence, rows, [], "parsed")["quality_state"] == "EMPTY_VALID"


def test_partial_without_unresolved_punches_exposes_unmatched_row():
    evidence = dict(rows=[dict(line_id="r1"), dict(line_id="r2", text="02 MA", bbox=[0, 1, 5, 2])],
                    punches=[dict(line_id="r1", word_index=2, direction="E", time="07:30")],
                    uncertain=[], relevance="attendance", has_absence=False)
    rows = [SimpleNamespace(line=SimpleNamespace(line_id="r1"))]
    events = [dict(source_line_id="r1", source_event_ref="doc:w2", event_kind="E",
                   event_time_hhmm="07:30", event_ts="2025-01-01 07:30:00")]
    result = validate_page(evidence, rows, events, "parsed")
    assert result["quality_state"] == "PARTIAL"
    assert result["unmatched_punches"] == 0
    assert evidence["validation"]["metrics"]["daily_rows"] == {"matched": 1, "total": 2}
    issue, = evidence["validation"]["issues"]
    assert issue["kind"] == "unmatched_daily_row" and issue["bbox"] == [0, 1, 5, 2]


def test_partial_without_candidates_exposes_unsupported_output_event():
    evidence = dict(rows=[], punches=[], uncertain=[], relevance="attendance", has_absence=False)
    events = [dict(event_id="one", source_line_id="r1", source_event_ref="doc:w2",
                   event_kind="E", event_time_hhmm="07:30", event_ts="2025-01-01 07:30:00")]
    result = validate_page(evidence, [], events, "parsed")
    assert result["quality_state"] == "PARTIAL"
    assert result["unmatched_punches"] == 0
    assert "unsupported_output_event" in result["quality_reasons"]
    assert "no_independent_punch_candidates" in result["quality_reasons"]
    issue, = evidence["validation"]["issues"]
    assert issue["event_id"] == "one" and issue["category"] == "validation_gap"
    assert evidence["validation"]["metrics"]["output_events"] == {"matched": 0, "total": 1}


def test_multi_heading_grid_preserves_candidate_clocks_without_inventing_direction():
    # Synthetic geometric analogue of a cartellino with missing E/U subheaders.
    words, lines = [], []
    rows = [
        [("Data", 17, 33), ("TIMBRATURE", 89, 167), ("ORE", 223, 243),
         ("ORE", 310, 322), ("CREDITO/DEBITO", 327, 386)],
        [("21 LU", 12, 31), ("222", 54, 65), ("6,58", 75, 90),
         ("14,19", 100, 120), ("7,00", 201, 217), ("6,00", 231, 249)],
        [("22 MA", 12, 31), ("13,34", 71, 90), ("20,15", 100, 120),
         ("6,15", 201, 217)],
        [("23 ME", 12, 31), ("6,00", 231, 249)],
    ]
    for i, tokens in enumerate(rows):
        y = 20 * i
        indices = []
        for text, x0, x1 in tokens:
            index = len(words)
            indices.append(index)
            words.append(dict(word_index=index, text=text, x0=x0, x1=x1, y0=y, y1=y+10))
        lines.append(dict(line_id=f"p1_l{i+1}", text=" ".join(t[0] for t in tokens),
                          word_indices=indices, x0=min(t[1] for t in tokens),
                          x1=max(t[2] for t in tokens), y0=y, y1=y+10))
    evidence = analyze_page(dict(page_no=1, words=words, lines=lines),
                            "\n".join(line["text"] for line in lines))
    assert len(evidence["rows"]) == 3
    assert [(p["time"], p["direction"]) for p in evidence["punches"]] == [
        ("06:58", None), ("14:19", None), ("13:34", None), ("20:15", None)]
    # With a different heading the new geometry must not be used.
    words[4]["text"] = "Note"
    lines[0]["text"] = "Data TIMBRATURE ORE ORE Note"
    evidence = analyze_page(dict(page_no=1, words=words, lines=lines),
                            "\n".join(line["text"] for line in lines))
    assert all(p["bbox"][0] >= 89 for p in evidence["punches"])
