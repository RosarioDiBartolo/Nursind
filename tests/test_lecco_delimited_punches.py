"""Regression coverage for marked and wrapped punches with accounting delimiters."""

from copy import deepcopy
from io import BytesIO
from pathlib import Path

import pytest
from reportlab.pdfgen.canvas import Canvas

from core.events.extraction import page_evidence, versioning
from core.events.extraction.parsers import column_punches
from core.pipeline.fingerprints import fingerprint
from core.semantic.direct_parse import complete
from core.semantic.parser_compatibility import SELECTORS
from core.semantic.publication import read_documents
from tests.test_punch_column_geometry import _parse, _semantic_page
from tests.test_s3_parsed import prepare
from tests.test_structural_engines import document


HEADER = [(10, "Data"), (65, "Ent-1"), (105, "Usc-1"), (145, "Ent-2"),
          (185, "Usc-2"), (216, "Mens"), (254, "Calc"), (290, "Cont.")]
BARS = [(216, "!"), (247, "!"), (350, "!"), (450, "!")]
SELECT = SELECTORS["lecco_delimited_punches.v1"]


def fixture(continuation=None, *, header=HEADER, joined="15,42M!14,36!"):
    before = [(10, "17"), (28, "Lu"), (65, "07,39"), (105, "14,36"),
              (145, "14,58"), (185, joined), (300, "8,44r")]
    after = [(10, "18"), (28, "Ma"), (105, "0,15r"), (145, "07,53"), (185, "14,22")]
    doc = document([header, before, continuation + BARS if continuation else BARS, after,
                    [(10, "19"), (28, "Me"), *BARS], [(10, "20"), (28, "Gi"), *BARS]])
    for word in doc["layout"]["pages"][0]["words"]:
        if word["text"] == joined and "!" in joined:
            word["x1"] = word["x0"] + len(joined) * (31 / 6)
    return doc


def test_joined_marker_keeps_token_and_continuation_keeps_physical_anchor():
    doc = fixture([(65, "15,42r"), (105, "17,14")])
    before = deepcopy(doc)
    events, raw = _parse(doc)
    assert [(e["event_kind"], e["event_time_hhmm"]) for e in events] == [
        ("E", "07:39"), ("U", "14:36"), ("E", "14:58"), ("U", "15:42"),
        ("E", "15:42"), ("U", "17:14"), ("U", "00:15"), ("E", "07:53"), ("U", "14:22"),
    ]
    assert raw["quality_state"] == "COMPLETE"
    assert doc == before and SELECT(doc["layout"]["pages"][0])
    page, _ = _semantic_page(doc, events, raw)
    entities = {e["id"]: e for e in page["entities"]}
    joined, *wrapped = [e for e in page["entities"] if e["type"] == "event"
                        and e["value"]["event_time_hhmm"] in {"15:42", "17:14"}]
    assert joined["value"]["event_raw"] == "15,42M!14,36!"
    for e in wrapped:
        assert e["value"]["event_ts"].startswith("2024-06-17")
        assert entities[e["parent_id"]]["anchor"]["line_ids"] == ("p1_l2",)
        assert e["anchor"]["line_ids"] == ("p1_l3",)
        assert len(e["anchor"]["word_indices"]) == 1
        assert e["value"]["source_origin"] == "layout_column"


@pytest.mark.parametrize(("mutate", "reason"), [
    ("distance", "delimited_continuation_unproven_date"),
    ("duplicate_slot", "delimited_continuation_unproven_slots"),
    ("joined_boundary", "delimited_punch_unproven_boundary"),
])
def test_unproven_reading_surfaces_a_specific_gap(mutate, reason):
    doc = fixture([(65, "15,42r"), (72 if mutate == "duplicate_slot" else 105, "17,14")])
    layout = doc["layout"]["pages"][0]
    if mutate == "distance":
        for i in layout["lines"][3]["word_indices"]:
            w = layout["words"][i]
            w["y0"] += 200
            w["y1"] += 200
    if mutate == "joined_boundary":
        word = next(w for w in layout["words"] if w["text"].startswith("15,42M"))
        word["x1"] += 40
    events, raw = _parse(doc)
    page, _ = _semantic_page(doc, events, raw)
    assert SELECT(layout)
    assert raw["review_required"]
    assert any(g["reason"] == reason for g in page["gaps"])
    assert "8,44r" not in {e["event_raw"] for e in events}
    blocked = "15,42M!14,36!" if mutate == "joined_boundary" else "15,42r"
    assert blocked not in {e["event_raw"] for e in events}


def test_collapsed_grid_keeps_a_marker_gap_without_assigning_direction():
    doc = fixture()
    layout = doc["layout"]["pages"][0]
    for i in layout["lines"][1]["word_indices"] + layout["lines"][2]["word_indices"]:
        layout["words"][i]["x0"] = layout["words"][i]["x1"] = 10
    events, raw = _parse(doc)
    page, _ = _semantic_page(doc, events, raw)
    assert SELECT(layout)
    assert raw["review_required"]
    assert not any(e["source_line_id"] == "p1_l2" for e in events)
    gaps = [g for g in page["gaps"] if g["reason"] == "delimited_punch_unproven_geometry"]
    assert gaps and any(g["anchor"]["line_ids"] == ("p1_l2",) for g in gaps)


def test_other_grid_does_not_repair_and_plain_continuation_is_a_target():
    control = fixture([(65, "15,42r"), (105, "17,14")], header=HEADER[:5])
    events, _ = _parse(control)
    assert not SELECT(control["layout"]["pages"][0])
    assert not {"15,42M!14,36!", "15,42r", "17,14"} & {e["event_raw"] for e in events}
    plain = document([HEADER, [(10, "17"), (28, "Lu"), (65, "7,39")],
                      [(65, "14,41"), (105, "15,49"), *BARS]])
    assert SELECT(plain["layout"]["pages"][0])
    accounting = document([HEADER, [(10, "17"), (28, "Lu"), (65, "7,39"), *BARS]])
    assert not SELECT(accounting["layout"]["pages"][0])


def test_composite_selector_covers_both_changes():
    combined = SELECTORS["d11_lecco_delimited_punches.v1"]
    lecco = fixture([(65, "14,41"), (105, "15,49")])["layout"]["pages"][0]
    only_d11 = document([[(10, "17"), (28, "Lu"), (65, "U18:3O")]])["layout"]["pages"][0]
    control = document([[(10, "17"), (28, "Lu"), (65, "U18:30")]])["layout"]["pages"][0]
    assert SELECT(lecco) and combined(lecco)
    assert not SELECT(only_d11) and combined(only_d11)
    assert not combined(control)


def _native_pdf(*args, **kwargs):
    stream = BytesIO()
    canvas = Canvas(stream)
    for i, row in enumerate([
        [(10, "Giugno 2024")], HEADER,
        [(10, "17"), (28, "Lu"), (65, "07,39"), (105, "14,36"), (145, "14,58"), (185, "15,42r")],
        [(65, "15,42r"), (105, "17,14"), *BARS],
        [(10, "18"), (28, "Ma"), (105, "0,15r"), (145, "07,53"), (185, "14,22")],
        [(10, "19"), (28, "Me"), *BARS],
        [(10, "20"), (28, "Gi"), *BARS],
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


@pytest.mark.parametrize(("old_version", "selector", "protected"), [
    ("1.1.5", "d11_lecco_delimited_punches.v1", False),
    ("1.1.6", "lecco_delimited_punches.v1", False),
    ("1.1.5", "d11_lecco_delimited_punches.v1", True),
    ("1.1.5", "d11_lecco_delimited_punches.v1", "mismatch"),
])
def test_selective_parse_documents_cli_reparses_ready_page_and_retains_control(
    tmp_path, monkeypatch, old_version, selector, protected,
):
    from core.config import load_lot_config
    from core.drive.io_json import write_json
    from core.drive.scan.inventory import location
    from core.events.extraction import page_analysis
    from core.workspace.store import Workspace
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "src/scripts"))
    import parse_documents
    from tests import test_s3_parsed

    monkeypatch.setattr(test_s3_parsed, "make_pdf", _native_pdf)
    cfg = prepare(tmp_path, monkeypatch)
    root = cfg.paths.pipeline_root
    block = root.parent.parent
    write_json(str(block / "manifest.json"), {"type": "block", "name": "block"})
    write_json(str(root.parent / "manifest.json"), {"type": "lot", "name": "lot", "drive_root_id": "root"})
    settings = block / "config.json"
    write_json(str(settings), {"steps": {}})
    assert load_lot_config(root.parent).paths.pipeline_root == root
    cli = ["--run", str(block), "--lot", "lot"]
    actual = versioning.current_parser()
    prior = dict(actual, parser_version=old_version, code_fingerprint="a" * 64)
    with monkeypatch.context() as baseline:
        baseline.setattr(column_punches, "scan", lambda *args: {})
        baseline.setattr(page_evidence, "scan", lambda *args: {})
        baseline.setattr(versioning, "current_parser", lambda: prior)
        assert parse_documents.main(cli) == 0
    before = list(read_documents(root, "parsed"))
    assert len(before) == 2 and all(complete(p) for d in before for p in d["pages"])
    path, lot = location(root)
    workspace = Workspace(path)
    first = before[0]["pages"][0]
    ref = first["page_ref"]
    manual_target = next(e["id"] for e in first["entities"] if e["type"] == "event"
                         and e["value"]["event_time_hhmm"] == "14:22")
    corrected = workspace.edit_event(lot, ref, "UPDATE", {"time": "14:23"}, manual_target, "Synthetic reading")
    original_sources = workspace.sources(lot)
    config = versioning.parser_config(5)
    patch = dict(schema="nursind.parser_patch.v1", id="lecco-delimited-punches",
                 selector=selector, scope="page",
                 **{"from": fingerprint([prior, config]), "to": fingerprint([actual, config])})
    if protected:
        from core.workspace.parsed import active, _protected_identity_snapshot
        with workspace.transaction() as db:
            generation = active(db, lot)["generation"]
            revision = workspace._revision(db)
            sealed = _protected_identity_snapshot(db, lot)
        patch["hold"] = dict(generation=generation, workspace_revision=revision,
                             expected_ready_added=3 if protected == "mismatch" else 4,
                             pages={ref: dict(layout_revision=first["diagnostics"]["layout_revision"],
                                              page_digest=fingerprint(first),
                                              reason="effective_identity_not_migrated")})
        stale = deepcopy(patch)
        stale["hold"]["workspace_revision"] -= 1
        write_json(str(settings), {"steps": {"extract_events": {"parser_patches": [stale]}}})
        assert parse_documents.main(cli) != 0
        assert list(read_documents(root, "parsed")) == before
    write_json(str(settings), {"steps": {"extract_events": {"parser_patches": [patch]}}})
    calls = []
    choose = page_analysis.choose_page_parser

    def counted(*args, **kwargs):
        calls.append(args[3])
        return choose(*args, **kwargs)

    monkeypatch.setattr(page_analysis, "choose_page_parser", counted)
    if protected == "mismatch":
        assert parse_documents.main(cli) != 0
        assert calls == [1]
        with workspace.transaction() as db:
            assert active(db, lot)["generation"] == generation
            assert workspace._revision(db) == revision
            assert _protected_identity_snapshot(db, lot) == sealed
        return
    assert parse_documents.main(cli) == 0
    after = list(read_documents(root, "parsed"))
    for old, new in zip(before, after):
        assert old["pages"][1] == new["pages"][1]
        if protected and old["pages"][0]["page_ref"] == ref:
            assert old == new
            continue
        old_ids = {e["id"] for e in old["pages"][0]["entities"] if e["type"] == "event"}
        events = {e["id"]: e for e in new["pages"][0]["entities"] if e["type"] == "event"}
        assert old_ids <= events.keys()
        assert {events[i]["value"]["event_raw"] for i in events.keys() - old_ids} == {"15,42r", "17,14", "0,15r"}
        assert len(events.keys() - old_ids) == 4
    assert workspace.sources(lot) == original_sources
    page = workspace.page(lot, ref)["page"]
    revised = next(e for e in page["entities"] if e["id"] == manual_target)
    assert revised == next(e for e in corrected["page"]["entities"] if e["id"] == manual_target)
    assert revised["value"]["event_time_hhmm"] == "14:23"
    expected_calls = [1] if protected else [1, 1]
    assert calls == expected_calls
    if protected:
        from core.workspace.parsed import active
        with workspace.transaction() as db:
            manifest = active(db, lot)
        audits = [a for d in manifest["parser"]["parser_compatibility"]["documents"].values() for a in d["audit"]]
        assert [a["page_ref"] for a in audits if a["decision"] == "hold"] == [ref]
        assert manifest["parser"]["parser_fingerprint"] != first["page_record"]["parser_run"]["parser_fingerprint"]
    assert parse_documents.main(cli) == 0
    assert calls == expected_calls
    if protected:
        # Removing the config alone cannot release an existing HOLD for a
        # subsequent parser upgrade; a proven migration must be supplied.
        write_json(str(settings), {"steps": {}})
        next_parser = dict(actual, parser_version="future", code_fingerprint="e" * 64)
        monkeypatch.setattr(versioning, "current_parser", lambda: next_parser)
        assert parse_documents.main(cli) != 0
        assert calls == expected_calls
        with workspace.transaction() as db:
            assert active(db, lot)["generation"] == manifest["generation"]
