"""Clock-first lines must never supply a day number from their hour."""
from copy import deepcopy

import pytest

from core.events.extraction.parsers.structural_rows import daily_header
from core.events.extraction.parsers.explicit_punches import ExplicitPunchesEngine
from core.events.extraction.page_evidence import analyze_page
from core.semantic.parser_compatibility import SELECTORS
from core.semantic.ocr_gaps import ocr_issues
from tests.test_structural_engines import document
from tests.test_punch_column_geometry import _parse, _semantic_page


def events_on(doc, line_id):
    return [(e.day, e.event_kind, e.event_time_hhmm, e.source_word_start)
            for row in ExplicitPunchesEngine().parse_document(doc) for e in row.events
            if e.line.line_id == line_id]


@pytest.mark.parametrize("raw", ["E14:14", "U19:15", "E 14:14", "e14:30[]-SF",
                                "U(24:00)95", "E1344", "U 0710", "E29:80"])
def test_explicit_clock_never_becomes_a_weekday_day_header(raw):
    assert daily_header(raw, (2024, 6)) is None
    assert daily_header("14 Ve E14:14", (2024, 6)) == (14, "VE")


@pytest.mark.parametrize("middle", [
    [(70, "E14:14"), (110, "U15:02")],
    [(70, "E14:14"), (82, "w"), (110, "U15:02"), (122, "I")],
    [(70, "e14:14[]-SF"), (110, "U15:02[05]-37")],
    [(70, "E"), (82, "14:14"), (94, "35"), (110, "U"), (122, "15:02"), (150, "|"), (170, "|")],
])
def test_continuation_requires_bracketed_date_lane_and_punch_columns(middle):
    doc = document([[(10, "17"), (28, "Lu"), (70, "E08:00"), (110, "U14:00")],
                    middle,
                    [(10, "18"), (28, "Ma"), (70, "E07:55"), (110, "U14:10")]])
    frozen = deepcopy(doc)
    events = events_on(doc, "p1_l2")
    assert [e[:3] for e in events] == [(17, "E", "14:14"), (17, "U", "15:02")]
    assert doc == frozen
    # Reading an hour as a day would produce day 14 here.
    assert not any(e[0] == 14 for e in events)
    assert SELECTORS["continuation_hour_as_day.v1"](doc["layout"]["pages"][0])


def test_same_baseline_printed_day_is_preferred_over_reading_order_previous_day():
    doc = document([[(10, "10"), (28, "Lu"), (70, "E08:00")],
                    [(70, "E14:14"), (110, "U15:02")],
                    [(10, "11"), (28, "Ma")],
                    [(10, "12"), (28, "Me"), (70, "E07:55")]])
    layout = doc["layout"]["pages"][0]
    for i in layout["lines"][3]["word_indices"]:
        layout["words"][i]["y0"] -= 16
        layout["words"][i]["y1"] -= 16
    assert [e[:3] for e in events_on(doc, "p1_l2")] == [(11, "E", "14:14"), (11, "U", "15:02")]


@pytest.mark.parametrize("after", [
    [],
    [[(10, "19"), (28, "Me"), (70, "E07:55")]],
    [[(10, "Totale")], [(10, "18"), (28, "Ma"), (70, "E07:55")]],
])
def test_unproven_day_is_not_inherited_and_remains_reviewable(after):
    doc = document([[(10, "17"), (28, "Lu"), (70, "E08:00")],
                    [(70, "E14:14"), (110, "U15:02")], *after])
    assert not events_on(doc, "p1_l2")
    layout = doc["layout"]["pages"][0]
    evidence = analyze_page(layout, doc["document"]["full_text"])
    # The gap is anchored to the observed punch; it is not a fabricated date.
    unresolved = [e for e in evidence["uncertain"] if e["line_id"] == "p1_l2"]
    assert {e["reason"] for e in unresolved} == {"continuation_date_unproven"}
    assert {e["time"] for e in unresolved} == {"14:14", "15:02"}
    events, record = _parse(doc)
    semantic, _ = _semantic_page(doc, events, record)
    assert any(g["reason"] == "continuation_date_unproven" for g in semantic["gaps"])
    for word in layout["words"]:
        word["confidence"] = 95
    assert any(g["reason"] == "continuation_date_unproven" for g in ocr_issues(layout, evidence))


def test_unaligned_or_accounting_continuation_is_not_admitted():
    for middle in ([(10, "E14:14"), (110, "U15:02")],
                   [(70, "E14:14"), (220, "U15:02")],
                   [(70, "E14:14"), (110, "U15:02"), (150, "06:00")]):
        doc = document([[(10, "17"), (28, "Lu"), (70, "E08:00"), (110, "U14:00")],
                        middle,
                        [(10, "18"), (28, "Ma"), (70, "E07:55"), (110, "U14:10")]])
        assert not events_on(doc, "p1_l2")


def _wrapped_with_totals(tail, heading="Mensa", *, next_day="18", other_header=False):
    rows = [[(10, "GG"), (65, "Timbrature"), (160, heading), (220, "Giustificativi")]]
    if other_header:
        rows.append([(10, "GG"), (65, "Timbrature"), (160, "Note")])
    return document([*rows,
                     [(10, "17"), (28, "Lu"), (70, "E08:00"), (110, "U14:00")],
                     [(70, "E14:14[]"), (110, "U15:02[05]"), tail],
                     [(10, next_day), (28, "Ma"), (70, "E07:55"), (110, "U14:10")]])


@pytest.mark.parametrize("tail", ["06:00", "09:30-10:30-TEST301A"])
def test_labelled_accounting_tail_preserves_the_signed_continuation(tail):
    doc = _wrapped_with_totals((220, tail))
    frozen = deepcopy(doc)
    assert events_on(doc, "p1_l3") == [(17, "E", "14:14", 0), (17, "U", "15:02", 1)]
    events, record = _parse(doc)
    assert len(events) == 6
    assert record["quality_state"] == "COMPLETE"
    dates = {row["line_id"]: row["date"] for row in record["_evidence"]["row_dates"]}
    assert dates["p1_l3"] == dates["p1_l2"] == "2024-06-17"
    assert doc == frozen


@pytest.mark.parametrize(("tail", "options"), [
    ((150, "06:00"), {}),  # still in the punch band
    ((155, "06:00"), {}),  # overlaps the accounting boundary
    ((220, "06:00"), {"heading": "Note"}),
    ((220, "06:00"), {"other_header": True}),
    ((220, "06:00"), {"next_day": "19"}),
    ((220, "E06:00"), {}),
    ((220, "09:30-10:30-E1234"), {}),
    ((220, "Totale"), {}),
])
def test_uncertain_tail_or_stale_header_cannot_supply_a_date(tail, options):
    doc = _wrapped_with_totals(tail, **options)
    assert not events_on(doc, "p1_l4" if options.get("other_header") else "p1_l3")


def test_selector_composition_is_a_conservative_superset():
    def layout(items):
        d = document(items)
        return d["layout"]["pages"][0]
    date = layout([[(70, "E14:14")]])
    d11 = layout([[(70, "|el955")]])
    ordinary = layout([[(10, "17 Lu"), (70, "E08:00")]])
    # Add a real title token to avoid malformed-empty-line fallback.
    for page in [date, d11, ordinary]:
        page["lines"] = page["lines"][1:]
    standalone = SELECTORS["continuation_hour_as_day.v1"]
    composed = SELECTORS["d11_lecco_continuation_day.v1"]
    assert standalone(date) and composed(date)
    assert not standalone(d11) and composed(d11)
    assert not standalone(ordinary) and not composed(ordinary)
    assert standalone({})


def _date_native_pdf(*args, **kwargs):
    from io import BytesIO
    from reportlab.pdfgen.canvas import Canvas
    stream = BytesIO()
    canvas = Canvas(stream)
    for i, row in enumerate([
        [(10, "Giugno 2024")],
        [(10, "17"), (28, "Lu"), (70, "E08:00"), (110, "U14:00")],
        [(70, "E14:14"), (110, "U15:02")],
        [(10, "18"), (28, "Ma"), (70, "E07:55"), (110, "U14:10")],
    ]):
        for x, token in row:
            canvas.setFont("Courier", 8)
            canvas.drawString(x, 790-i*10, token)
    canvas.showPage()
    canvas.drawString(10, 810, "RIEPILOGO CONTATORI TEORICO ASSENZE")
    for i in range(8):
        canvas.drawString(10, 790-i*20, "Riepilogo saldo permessi ferie straordinari maturato goduto residuo")
    canvas.save()
    return stream.getvalue()


@pytest.mark.parametrize("mode", ["verified", "unexpected_date", "wrong_source", "unguarded"])
def test_date_change_cli_guard_is_atomic_and_preserves_sources(tmp_path, monkeypatch, mode):
    from pathlib import Path
    from core.drive.io_json import write_json
    from core.drive.scan.inventory import location
    from core.events.extraction import versioning
    from core.events.extraction.parsers import structural_rows
    from core.pipeline.fingerprints import fingerprint
    from core.semantic.publication import read_documents
    from core.workspace.parsed import active, _protected_identity_snapshot
    from core.workspace.store import Workspace
    from tests import test_s3_parsed

    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "src/scripts"))
    import parse_documents

    monkeypatch.setattr(test_s3_parsed, "make_pdf", _date_native_pdf)
    cfg = test_s3_parsed.prepare(tmp_path, monkeypatch)
    root = cfg.paths.pipeline_root
    block = root.parent.parent
    write_json(str(block / "manifest.json"), {"type": "block", "name": "block"})
    write_json(str(root.parent / "manifest.json"), {"type": "lot", "name": "lot", "drive_root_id": "root"})
    settings = block / "config.json"
    write_json(str(settings), {"steps": {}})
    cli = ["--run", str(block), "--lot", "lot"]
    actual = versioning.current_parser()
    prior = dict(actual, parser_version="1.1.7", code_fingerprint="a" * 64)
    with monkeypatch.context() as baseline:
        baseline.setattr(structural_rows, "explicit_clock_prefix", lambda text: False)
        baseline.setattr(versioning, "current_parser", lambda: prior)
        assert parse_documents.main(cli) == 0
    before = list(read_documents(root, "parsed"))
    path, lot = location(root)
    ws = Workspace(path)
    first = before[0]["pages"][0]
    ref = first["page_ref"]
    manual_target = next(e["id"] for e in first["entities"] if e["type"] == "event"
                         and e["value"]["event_time_hhmm"] == "14:10")
    ws.edit_event(lot, ref, "UPDATE", {"time": "14:11"}, manual_target, "Synthetic correction")
    config = versioning.parser_config(5)
    patch = dict(schema="nursind.parser_patch.v1", id="date-synthetic", scope="page",
                 selector="continuation_hour_as_day.v1",
                 **{"from": fingerprint([prior, config]), "to": fingerprint([actual, config])})
    with ws.transaction() as db:
        generation, revision = active(db, lot)["generation"], ws._revision(db)
        sealed = _protected_identity_snapshot(db, lot)
    changes = {}
    for d in before:
        p = d["pages"][0]
        expected = {}
        for e in p["entities"]:
            if e["type"] != "event" or e["value"]["event_time_hhmm"] not in {"14:14", "15:02"}:
                continue
            value = e["value"]
            assert value["event_ts"].startswith("2024-06-14")
            expected[e["id"]] = dict(old_ts=value["event_ts"],
                new_ts=value["event_ts"].replace("2024-06-14", "2024-06-17"),
                time=value["event_time_hhmm"], direction=value["event_kind"],
                anchor_digest=fingerprint(e["anchor"]))
        assert len(expected) == 2
        changes[p["page_ref"]] = dict(source_digest=p["integration_context"]["page"]["source_digest"],
                                     layout_revision=p["diagnostics"]["layout_revision"], events=expected)
    if mode != "unguarded":
        patch["hold"] = dict(generation=generation, workspace_revision=revision, pages={},
                             expected_ready_added=0, date_changes=changes)
    if mode == "wrong_source":
        changes[ref]["source_digest"] = "0" * 64
    if mode == "unexpected_date":
        proof = next(iter(changes[ref]["events"].values()))
        proof["new_ts"] = proof["new_ts"].replace("2024-06-17", "2024-06-19")
    write_json(str(settings), {"steps": {"extract_events": {"parser_patches": [patch]}}})
    result = parse_documents.main(cli)
    with ws.transaction() as db:
        current = active(db, lot)
        after = _protected_identity_snapshot(db, lot)
        if mode != "verified":
            assert result != 0
            assert current["generation"] == generation
            assert ws._revision(db) == revision
            assert after == sealed
            return
        assert result == 0
        assert current["generation"] != generation
        assert after[1] == sealed[1]
        assert after[0].keys() == sealed[0].keys()
        for key, value in sealed[0].items():
            proof = changes.get(key[0], {}).get("events", {}).get(key[1])
            assert after[0][key] == ((proof["new_ts"], proof["direction"], proof["time"]) if proof else value)
    reparsed = list(read_documents(root, "parsed"))
    assert all(a["pages"][1] == b["pages"][1] for a,b in zip(before, reparsed))
    assert parse_documents.main(cli) == 0




def test_guard_rejects_lost_identity_unexpected_new_ready_and_mutated_source():
    from core.workspace.parsed import _check_hold_result
    from core.semantic.parser_compatibility import valid_hold
    ref = "fixture.json#p1"
    id1, id2 = "event:" + "a" * 64, "event:" + "b" * 64
    before = {(ref,id1): ("2024-06-14 14:14:00", "E", "14:14"),
              (ref,id2): ("2024-06-18 07:55:00", "E", "07:55")}
    source = {("source", ref, "event", "ai", "{}", 1)}
    changes = {ref: {"source_digest":"d" * 64, "layout_revision":"e" * 64,
        "events":{id1: {"old_ts":"2024-06-14 14:14:00", "new_ts":"2024-06-17 14:14:00",
                       "direction":"E", "time":"14:14", "anchor_digest":"f" * 64}}}}
    guard = dict(generation="generation", workspace_revision=123, pages={},
                 expected_ready_added=0, date_changes=changes)
    assert valid_hold(guard)
    revised = dict(before, **{})
    revised[(ref,id1)] = ("2024-06-17 14:14:00", "E", "14:14")
    _check_hold_result((before,source), (revised,source), guard)
    for result in (({(ref,id1):revised[(ref,id1)]}, source),
                   (dict(revised, **{}) | {(ref,id2):("2024-06-19 07:55:00", "E", "07:55")}, source),
                   (revised | {(ref,"event:"+"c"*64):("2024-06-19 07:55:00", "E", "07:55")}, source),
                   (revised, {("source", ref, "event", "ai", "{}", 0)})):
        with pytest.raises(ValueError, match="sealed sources or Effective delivery identities"):
            _check_hold_result((before,source), result, guard)
    changed = deepcopy(guard)
    changed["date_changes"][ref]["events"][id1]["new_ts"] = "2024-06-17 14:15:00"
    assert not valid_hold(changed)
