"""Structural evidence through the normal page parser."""

from copy import deepcopy
from datetime import date
from pathlib import Path

import pytest

from core.events.extraction.page_analysis import parse_document_pages
from core.events.extraction.saved_frame import turn
from core.parsing import calendar_dow
from core.pdf import group_words_into_lines
from core.pipeline.fingerprints import fingerprint


def layout(n, lines):
    words = []
    for y, row in enumerate(lines, 1):
        for x, t in row:
            words.append(
                dict(
                    text=t, word_index=len(words), x0=x, x1=x + len(t) * 3, y0=y * 10, y1=y * 10 + 5
                )
            )
    return dict(
        page_no=n,
        width=400,
        height=500,
        words=words,
        lines=group_words_into_lines(words, page_index=n, y_tolerance=3),
    )


def parse(pages, **changes):
    context = dict(source_doc_json="frozen.json", source_employee="test", source_employee_id="1")
    context.update(changes)
    doc = dict(
        layout=dict(pages=pages),
        document=dict(full_text=""),
        source=dict(employee="test", employee_id="1"),
        extraction=dict(source_sha256="b" * 64),
    )
    before = deepcopy(doc)
    result, events, records, *_ = parse_document_pages(
        document=doc,
        source_context=context,
        source_path=Path("frozen.json"),
        max_unmatched_examples_per_file=1,
    )
    assert doc == before and result["status"] == "ok"
    return [e for e in events if e["source_page_no"] == pages[-1]["page_no"]], records[-1]


def calendar():
    lines = [
        [(10, "Luglio"), (34, "2016")],
        [
            (1, "Giorno"),
            (70, "Timbrature"),
            (155, "Tot."),
            (190, "Orario"),
            (215, "di"),
            (230, "lavoro"),
        ],
    ]
    for day in range(1, 32):
        lines.append(
            [(2, str(day)), (11, calendar_dow(date(2016, 7, day))), (40, "06:32"), (150, "06:30")]
        )
    return layout(1, lines)


@pytest.mark.parametrize("delta", [0, 90, 180, 270])
def test_relative_calendar(delta):
    source = turn(calendar(), delta)
    events, page = parse([source])
    proof = page["_evidence"]["structural_orientation"]
    assert proof["delta_ccw"] == (-delta) % 360
    assert proof["parent"] == fingerprint(source) == page["_evidence"]["layout_revision"]
    assert len(proof["rows"]) == 31 and not events
    assert proof["direction"] is None
    assert all(len(r["unsigned"]) == len(r["boundary"]) == 1 for r in proof["rows"])


@pytest.mark.parametrize("change", ["duplicate", "missing", "invalid", "weekday"])
def test_no_forced_frame(change):
    source = turn(calendar(), 270)
    if change == "duplicate":
        source["words"][1]["word_index"] = 0
    elif change == "missing":
        del source["height"]
    elif change == "invalid":
        source["words"][1]["x0"] = -1
    else:
        source["words"][9]["text"] = "XX"
    _, page = parse([source])
    assert page["_evidence"]["structural_orientation"]["status"] == "HOLD"


def pair(change=None):
    labels = [(2, "Data"), (100, "Ent"), (140, "Usc"), (180, "Ent"), (220, "Usc")]
    left = [
        [(2, "Elenco"), (30, "Timbrature"), (75, "Febbraio"), (108, "2021")],
        [(2, "Matricola"), (40, "1")],
        labels,
    ]
    right = [labels.copy()]
    days = "lunedi martedi mercoledi giovedi venerdi sabato domenica".split()
    for i in range(1, 29):
        row = [(2, str(i)), (15, days[(i - 1) % 7])]
        if i == 27:
            row.extend([(140, "U"), (145, "07:00"), (180, "E"), (185, "20:37")])
        (left if i <= 25 else right).append(row)
    right.extend(
        [
            [
                (2, "Totali"),
                (25, "mensili"),
                (50, "nel"),
                (65, "mese"),
                (85, "di"),
                (100, "Febbraio"),
            ],
            [(20, "Riepilogo"), (100, "2021")],
        ]
    )
    if change == "person":
        right.insert(0, [(2, "Matricola"), (40, "2")])
    if change == "collision":
        right[2][2] = (140, "E")
    if change == "columns":
        right[0][1] = (100, "Usc")
    if change == "month":
        right[-2][-1] = (100, "Settembre")
    if change == "gap":
        right.pop(1)
    return [layout(1, left), layout(2, right)]


def test_empty_first_slot_does_not_change_sign():
    events, page = parse(pair())
    proof = page["_evidence"]["adjacent_period"]
    assert not proof["reasons"]
    assert page["year_month_source"] == "adjacent_printed_summary"
    assert [(e["event_kind"], e["event_time_hhmm"]) for e in events] == [
        ("U", "07:00"),
        ("E", "20:37"),
    ]
    witnesses = next(r for r in proof["positions"] if r["events"])
    assert [w["position"] for w in witnesses["events"]] == [2, 3]
    assert not witnesses["cells"][0]["indices"]


@pytest.mark.parametrize(
    "change", ["person", "identity", "collision", "columns", "month", "gap", "history"]
)
def test_continuation_veto(change):
    context = {}
    if change == "history":
        context["prior_periods"] = {"2": [2021, 3]}
    if change == "identity":
        context["source_employee_id"] = "2"
    events, page = parse(pair(change), **context)
    assert page["_evidence"]["adjacent_period"]["reasons"]
    assert not events


@pytest.mark.parametrize("orphan", [False, True])
def test_document_service_never_dates_a_continuation_from_filename(orphan):
    from core.events.extraction.service import _process_one_document

    pages = pair()
    if orphan:
        pages = pages[1:]
    doc = dict(
        layout=dict(pages=pages),
        document=dict(full_text=""),
        source=dict(employee="test", employee_id="1", file_name="febbraio2021.pdf"),
        extraction=dict(source_sha256="b" * 64),
    )
    original = deepcopy(doc)
    result, events, records, *_ = _process_one_document(
        {"doc_json": "test.json"},
        input_dir=None,
        max_unmatched_examples_per_file=1,
        payload_override=doc,
    )
    assert result["status"] == "ok" and doc == original
    last = records[-1]
    if orphan:
        assert not events and last["page_month"] is None
        assert last["_evidence"]["adjacent_period"]["reasons"] == ["previous_title_unverified"]
    else:
        assert last["year_month_source"] == "adjacent_printed_summary"
        assert len(last["_evidence"]["page_date"]["anchors"]) == 2 and len(events) == 2
