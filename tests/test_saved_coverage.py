import json
import sqlite3
import logging
import time

import pytest

from core.workspace.saved_coverage import digest, pairing_issues, reconcile_rows, verify_regions
from scripts import audit_saved_coverage as cli


def event(ts, kind, ref, **extra):
    return dict(event_ts=ts, event_kind=kind, _coverage_ref=ref, **extra)


@pytest.mark.parametrize("clock,expected", [
    ("08:01", {}), ("12:00", {}), ("12:01", {"a": 1, "b": 1}),
])
def test_midnight_and_limit(clock, expected):
    events = [event("2025-12-31 20:00", "E", "a"), event("2026-01-01 " + clock, "U", "b")]
    assert pairing_issues(events) == expected
    assert pairing_issues(events[:1]) == {"a": 1}


def test_duplicates_midnight_and_zero_duration():
    start = event("2026-01-01 08:00", "E", "a")
    assert not pairing_issues([start, start.copy(), event("2026-01-01 16:00", "U", "b"),
                               event("2026-01-02 00:00", "E", "c")])
    assert pairing_issues([start, event("2026-01-01 08:00", "U", "b")]) == {"a": 1, "b": 1}


def test_employee_history_excludes_other_people_and_lots():
    from core.workspace.saved_coverage_audit import update_pairing

    db = sqlite3.connect(":memory:")
    try:
        db.execute("CREATE TABLE explorer_projection(lot,ref,stage,payload)")
        db.execute("CREATE TABLE ready_projection(lot,ref,payload)")
        def add(lot, person, ref, ts, kind):
            db.execute("INSERT INTO explorer_projection VALUES(?,?,'effective',?)",
                       (lot, ref, json.dumps(dict(employee_id=person))))
            db.execute("INSERT INTO ready_projection VALUES(?,?,?)",
                       (lot, ref, json.dumps(event(ts, kind, ref))))
        add("L", "P", "a", "2026-01-31 20:00", "E")
        add("L", "Q", "q", "2026-02-01 08:00", "U")
        add("X", "P", "x", "2026-02-01 08:00", "U")
        refs = {"k": [(("L", "a"), {"employee_id": "P"})]}
        row = dict(key="k", events="1", reason="bound_rows", eu=99)
        update_pairing(db, refs, [row])
        assert row["eu"] == 1
        add("L", "P", "outside", "2026-02-01 09:00", "U")
        update_pairing(db, refs, [row])
        assert row["eu"] == 0 and row["reason"] == "bound_rows"
        with pytest.raises(ValueError, match="inconsistent Effective"):
            update_pairing(db, refs, [dict(row, events=2)])
        stale = dict(row, reason="detail_changed", eu=4)
        update_pairing(db, refs, [stale])
        assert stale["eu"] == "" and stale["pair_scope"] == ""
        add("L", "P", "invalid", "invalid", "U")
        update_pairing(db, refs, [row])
        assert row["eu"] == "" and row["pair_scope"] == "invalid_history"
        refs["k"][0][1].clear()
        update_pairing(db, refs, [row])
        assert row["eu"] == "" and row["pair_scope"] == "unknown_employee"
    finally:
        db.close()


def test_negative_is_bound_to_physical_page_and_frame():
    task = dict(date="2026-01-01", roi="r", bbox=[1, 2, 3, 4])
    receipt = dict(key="k", source="s", frame="f", policy="p", task=task,
                   ink=dict(glyph_like_ink=False, raster_sha256="hash"), status="no_glyph_unverified")
    receipt["checksum"] = digest(receipt)
    region = dict(**task, search="a", status=receipt["status"], receipt=receipt)
    payload = dict(frame="f", regions=[region])
    def check(key):
        return verify_regions(("s", "p", "complete", digest(payload), payload), key, "f", "2026-01")
    assert check("k") == ("", 1)
    assert check("other")[0]
    receipt["ink"]["glyph_like_ink"] = True
    assert check("k")[0]


def test_two_occurrences_in_one_zone_and_equal_count_conflicts():
    common = dict(expected_date="2026-01-01", line_id="l", gap_ids=[])
    searches = [dict(common, kind="observed_daily_row", event_ids=["a", "b"]),
                dict(common, kind="expected_punch_lane", search_id="x", event_ids=["a"])]
    checkpoint = dict(search_sha=digest(searches), regions=[dict(search="x", status="anchored")])
    ready = {"a": ("2026-01-01 07:00:00", "E"), "b": ("2026-01-01 13:00:00", "U")}
    entities, tokens = [], []
    for i, (eid, (ts, direction)) in enumerate(ready.items()):
        value = dict(event_id=eid, event_ts=ts, event_kind=direction)
        entities.append(dict(id=eid, type="event", anchor=dict(boxes=[[1, 2, 3, 4]]), value=value))
        tokens.append(dict(status="matched", event_id=eid, line_id="l", time=ts[11:16],
                           direction=direction, page_word_index=i))
    page = dict(entities=entities, diagnostics=dict(punches=tokens))
    assert not reconcile_rows(searches, checkpoint, page, ready)
    for conflict in [("2026-01-02 13:00:00", "U"), ("2026-01-01 13:01:00", "U"),
                     ("2026-01-01 13:00:00", "E")]:
        assert reconcile_rows(searches, checkpoint, page, dict(ready, b=conflict))
    assert reconcile_rows(searches, checkpoint, page, {"a": ready["a"], "c": ready["b"]})
    searches[0]["event_ids"] = ["a", "a"]
    checkpoint["search_sha"] = digest(searches)
    assert reconcile_rows(searches, checkpoint, page, ready) == "row_multiplicity"


def frozen_fixture(tmp_path):
    root = tmp_path / "diagnostics/saved-coverage/accepted"
    root.mkdir(parents=True)
    (root / "pages.csv").write_text("key;lot\nfrozen;A\n")
    (root / "summary.json").write_text(json.dumps(dict(pages=1, revision=3, reasons={}, lots={})))
    return ["--runs", str(tmp_path)]


def test_closed_without_workspace_or_evidence(tmp_path, capsys):
    args = frozen_fixture(tmp_path)
    assert cli.main(args) == 0
    assert "0 rechecked" in capsys.readouterr().out
    scope = tmp_path / "scope.csv"
    scope.write_text("key;lot\nfrozen;B\nfrozen;C\n")
    assert cli.main(args + ["--scope", str(scope), "--compare", "absent", "--json"]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["processed"] == 0 and result["reused"] == 1


@pytest.mark.parametrize("flags,reason,code", [([], "bound_rows", 0), (["--verbose"], "alias_changed", 2),
                                               (["--json"], "open_zones", 0)])
def test_cli(monkeypatch, tmp_path, capsys, flags, reason, code):
    def run(runs, pending, archive):
        assert list(pending) == ["new"]
        return 5, [dict(reason=reason, lot="l", eu=0)]
    monkeypatch.setattr(cli, "run", run)
    scope = tmp_path / "scope.csv"
    scope.write_text("key;lot\nfrozen;B\nnew;C\n")
    args = frozen_fixture(tmp_path) + ["--archive", ".", "--scope", str(scope),
                                      "--output", str(tmp_path / "out"), *flags]
    assert cli.main(args) == code
    printed = capsys.readouterr().out
    if "--json" in flags:
        assert json.loads(printed)["reasons"] == {reason: 1}
    else:
        assert printed == f"Revision 5, 1 pages, {int(code == 2)} changed, 1 archived. {tmp_path / 'out'}\n"


def test_progress_during_wait(caplog):
    from core.pipeline.completion import track_progress
    with caplog.at_level(logging.INFO):
        for _ in track_progress([1], total=1, stage="coverage wait", interval=0.02):
            time.sleep(0.12)
    assert sum("coverage wait" in r.message for r in caplog.records) >= 3
