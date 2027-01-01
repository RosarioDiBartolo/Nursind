"""Fixture-only tests for diagnostic alignment and replay on frozen evidence."""

from contextlib import nullcontext
from copy import deepcopy
import logging
from pathlib import Path
import sqlite3
import time

import pytest

from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation
from core.workspace import medium_compare as mc
from core.workspace.medium_compare import alignment as align
from core.workspace.medium_compare.comparison import _balance, _previous, _unique_cells
from core.workspace.medium_compare.replay import replay
from core.workspace.medium_compare.snapshots import Source, page_allowed, verify


KEY = "a" * 64 + "-2"
VALUE = ("2025-01-03", "E", "07:20")
OBS = dict(time="07:20", day=3, direction="E", bbox=[.1, .2, .3, .4])


def _layout(text, box=(.1, .2, .3, .4), angle=0):
    word = dict(word_index=4, text=text, x0=box[0], y0=box[1], x1=box[2], y1=box[3])
    return dict(words=[word], rotation_ccw=angle, width=1, height=1, page_no=2)


@pytest.mark.parametrize("angle,box", [
    (0, (.1, .2, .3, .4)), (90, (.2, .7, .4, .9)),
    (180, (.7, .6, .9, .8)), (270, (.6, .1, .8, .3)),
])
def test_position_uses_both_centres_before_reading_time(angle, box):
    layout = _layout("07:10U", box, angle)
    found, ambiguous = align.locate([OBS], layout)
    assert not ambiguous and found[0]["direction_conflict"] and not found[0]["same_time"]
    assert found[0]["word_index"] == 4
    assert align.locate([{**OBS, "bbox": [.1, -.1, .3, .4]}], layout) == ({}, set())


def test_repeated_values_never_break_positional_ties():
    layout = _layout("07:20")
    assert align.locate([OBS, OBS], layout) == ({}, {0, 1})
    layout["words"].append(dict(layout["words"][0], word_index=9, text="08:10"))
    assert align.locate([OBS], layout) == ({}, {0})
    layout["words"][1]["word_index"] = 4
    with pytest.raises(ValueError, match="duplicate_word_index"):
        align.locate([OBS], layout)
    assert not align.locate([OBS], _layout("07:20 09:00"))[0]
    assert not align.locate([OBS], _layout("24:15"))[0]
    assert align.locate([OBS], _layout("E07:20U"))[0][0]["conflicting_markers"]


def test_id_and_multiplicity_are_independent():
    ready = {"a": VALUE, "b": VALUE}
    assert not align.active_links([OBS], ready)
    assert not align.active_links([OBS, OBS], {"a": VALUE})
    assert not align.active_links([dict(OBS, date="2024-01-03")], {"a": VALUE})
    assert align.active_links([OBS], {"a": VALUE}) == {0: "a"}
    h = dict(events=[VALUE], cells={"slot": (VALUE, [], True)})
    m = dict(events=[VALUE, VALUE, VALUE])
    counts = _balance(h, m, ready)
    assert counts["either_ready"] == 2 and counts["extra_medium"] == 1
    assert counts["both_ready"] == counts["medium_only_ready"] == 1
    assert not _unique_cells(h, ready)
    assert _unique_cells(h, {"a": VALUE}) == {"a": "slot"}
    assert align.event_value(dict(event_ts="2024-03-01T00:00", event_time_hhmm="24:00",
                                  event_kind="U")) == ("2024-02-29", "U", "24:00")


def _receipt():
    row = dict(sha256=KEY[:64], physical_page=2)
    old = _layout("07:15")
    new = dict(_layout("07:20"), ocr_engine="PP-OCRv6-medium")
    producer = dict(runtime=dict(model="PP-OCRv6 Medium"))
    geo = dict(layout_revision=fingerprint(old), rotation_ccw=0)
    data = dict(
        schema="nursind.diagnostic_page_ocr.v1", pdf_sha256=row["sha256"], physical_page=2,
        input_manifest_row_sha256=fingerprint(row), use="diagnostic_only", outcome="read",
        producer=producer, producer_sha256=fingerprint(producer), layout={"pages": [new]},
        binding=dict(operational_recovery=False, revision=3, geometry=geo),
        frame=dict(geo, oriented_points=[1, 1]),
    )
    return dict(data, receipt_sha256=fingerprint(data)), row, old


def test_tampering_and_cross_page_rebinding_fail_closed():
    receipt, row, old = _receipt()
    assert verify(receipt, row, old, 3)[1] == receipt["receipt_sha256"]
    bad = deepcopy(receipt)
    bad["layout"]["pages"][0]["words"].clear()
    for data, item, layout, rev in [
        (bad, row, old, 3), (receipt, row, old, 4), (receipt, dict(row, physical_page=1), old, 3),
        (receipt, row, dict(old, page_no=1), 3),
    ]:
        with pytest.raises(ValueError):
            verify(data, item, layout, rev)


def test_safety_checks_precede_database_access():
    decision = dict(scope="protected", current_ref="r")
    row = dict(blind=False, aliases=[dict(lot="lot")])
    for excluded, override, fields in [
        ({KEY}, {}, {}), (set(), dict(scope="history_uncertain"), {}),
        (set(), dict(archived_at_cutover=True), {}), (set(), {}, dict(blind=True)),
        (set(), {}, dict(aliases=[{}, {}])),
    ]:
        index = (None, {(KEY[:64], 2): dict(row, **fields)},
                 {"decisions": {KEY: dict(decision, **override)}})
        assert Source(None, index, excluded, 3).reference(KEY) is None
    assert not page_allowed({"manual_reviewed": True})
    assert not page_allowed(dict(event_coverage=dict(not_recovered_reasons=dict(manual_override=True))))


@pytest.mark.parametrize("aliases,held", [(2, False), (1, True)])
def test_current_reference_veto_overrides_frozen_manifest(aliases, held):
    class Guard:
        def execute(self, sql, args=()):
            if "FROM documents" in sql:
                return [("lot", "doc", KEY[:64])] * aliases
            if "FROM pages" in sql:
                return [("ref",)]
            assert "canonical_review_history" in sql and held
            return self

        def fetchone(self):
            return (1,)

    row = dict(blind=False, aliases=[dict(lot="lot")])
    decisions = {KEY: dict(scope="protected", current_ref="ref")}
    source = Source(Guard(), (None, {(KEY[:64], 2): row}, {"decisions": decisions}), set(), 3)
    assert source.reference(KEY) is None


def test_no_adjacency_on_identity_mismatch_or_missing_identity():
    class Frozen:
        def reference(self, key, *, previous=False):
            assert previous
            return {}, ("lot", "prev"), {}

        def historical(self, ref):
            return {"page_record": dict(source_employee="A", source_employee_id="1")}, {}

    for employee in (None, "B"):
        current = {"page_record": dict(source_employee=employee, source_employee_id="1")}
        assert _previous(Frozen(), KEY, ("lot", "ref"), current) == ("identity_unbound", None)
    with pytest.raises(ValueError, match="unbound_previous"):
        replay(KEY, dict(_layout("07:20"), lines=[]), dict(page_no=1))


@pytest.mark.parametrize("origin,payload,active", [
    ("manual", "{}", 1), ("manual", "{}", 0),
    ("legacy", '{"source_origin":"manual_integration"}', 1),
    ("legacy", '{"source_origin":"human_observation"}', 0),
])
def test_manual_history_prevents_adjacency_before_loading_previous_layout(origin, payload, active):
    row = dict(blind=False, aliases=[dict(lot="lot")])
    decisions = {KEY: dict(scope="protected", current_ref="ref")}
    db = sqlite3.connect(":memory:")
    try:
        db.executescript("""
            CREATE TABLE pages(lot,doc,number,ref);
            INSERT INTO pages VALUES('lot','doc',2,'ref');
            CREATE TABLE canonical_review_history(lot,ref,status);
            CREATE TABLE sources(lot,ref,kind,origin,payload,active);
            CREATE TABLE explorer_projection(lot,ref,stage,payload);
        """)
        db.execute("INSERT INTO sources VALUES('lot','ref','history',?,?,?)", (origin, payload, active))
        db.execute("INSERT INTO explorer_projection VALUES('lot','ref','effective',"
                   "json_object('source_sha256',?,'page',2,'ref','ref'))", (KEY[:64],))
        source = Source(db, (None, {(KEY[:64], 2): row}, {"decisions": decisions}), set(), 3)
        source.documents = {KEY[:64]: [("lot", "doc")]}
        assert source.reference(KEY) is not None
        assert source.reference(KEY, previous=True) is None
        db.execute("DELETE FROM sources")
        assert source.reference(KEY, previous=True) is not None
    finally:
        db.close()


def test_batch_digest_heartbeat_and_no_partial_success(monkeypatch, caplog):
    monkeypatch.setattr(mc, "snapshot", lambda *_: nullcontext(None))
    monkeypatch.setattr(mc, "current_parser", lambda: dict(parser_version="test"))
    monkeypatch.setattr(mc, "progress_operation",
                        lambda name, total, interval: progress_operation(name, total=total, interval=.01))
    caplog.set_level(logging.INFO)

    def compare(_, k):
        time.sleep(.05)
        if k != KEY:
            raise ValueError("outside_comparison_scope")
        return dict(summary={"ready": 1})

    monkeypatch.setattr(mc, "compare_one", compare)
    args = dict(workspace=Path("unused"), medium=Path("unused"), archive=Path("unused"))
    short = mc.compare_batch(keys=[KEY], **args)
    detailed = mc.compare_batch(keys=[KEY], **args, detailed=True)
    assert "pages" not in short and detailed["digest"] == short["digest"]
    assert detailed["summary"] == {"ready": 1}
    assert "heartbeat" in caplog.text and "stato=success" in caplog.text
    with pytest.raises(ValueError, match="outside_comparison_scope"):
        mc.compare_batch(keys=[KEY, "b" * 64 + "-2"], **args)
    assert "stato=failed" in caplog.text
    with pytest.raises(ValueError, match="invalid_batch"):
        mc.compare_batch(keys=[KEY, KEY], **args)
