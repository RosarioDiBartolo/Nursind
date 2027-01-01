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
    root = tmp_path / "recovery/accepted"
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


@pytest.fixture
def current_workspace(tmp_path):
    from core.workspace.canonical_page_state import POLICY

    root = tmp_path / "recovery/accepted"
    root.mkdir(parents=True)
    sha = "a" * 64
    lot = "Block/A/artifacts"
    (root / "pages.csv").write_text(
        "key;lot;reason;current_events\n"
        f"{sha}-1;{lot};open_residual;9\n"
        f"{sha}-2;{lot};bound_rows;0\n"
        f"{sha}-3;{lot};bound_rows;9\n"
        f"{sha}-4;{lot};bound_rows;\n"
        f"{sha}-5;{lot};archived_discrepancy;1\n")
    (root / "summary.json").write_text(json.dumps(dict(
        revision=1, pages=5, reasons=dict(open_residual=1, bound_rows=3, archived_discrepancy=1))))
    db = sqlite3.connect(tmp_path / ".workspace.sqlite")
    try:
        db.executescript("""
            CREATE TABLE metadata(key,value);
            INSERT INTO metadata VALUES('revision',5);
            CREATE TABLE explorer_projection(lot,stage,payload,ref);
        """)

        def add(page, directory=lot, stage="effective", **changes):
            row = dict(source_sha256=sha, page=page, employee_id="private-id", events=0,
                       page_state_policy=POLICY, page_state_stage="effective", page_state="READY",
                       page_state_reason="no_operational_gap", coverage_basis="user_attested",
                       independent_coverage_confirmed=False, review_status="not_reviewed",
                       diagnostic_only=False, operational_queue_eligible=False, residual_gaps=[])
            row.update(changes)
            db.execute("INSERT INTO explorer_projection VALUES(?,?,?,?)",
                       (directory, stage, json.dumps(row), f"doc#p{page}"))

        add(1, events=9, page_state="REVIEW_REQUIRED", page_state_reason="operational_gap",
            review_status="ok", residual_gaps=[dict(reason="open"), dict(reason="open")])
        add(1, "Other/B/artifacts", employee_id="other", events=9)
        add(2, review_status="partial")
        add(3, events=2)
        add(4)
        add(5, events=1)
        add(6, coverage_reason="printed_repetition_shortfall")
        add(7, review_status="partial", independent_coverage_confirmed=True,
            coverage_basis="independent_whole_page")
        add(8, page_state="EXCLUDED", page_state_reason="not_attendance")
        add(9, page_state="CLOSED_WITH_LIMITATIONS", page_state_reason="accepted_limitation")
        add(10, stage="parsed")
        add(11, ":parse:staging")
        db.commit()
    finally:
        db.close()
    return ["--runs", str(tmp_path), "--current"]


@pytest.mark.parametrize("flags", [[], ["--verbose"], ["--json"]])
def test_current_coverage_lookup(current_workspace, tmp_path, flags, capsys, caplog):
    path = tmp_path / ".workspace.sqlite"
    before = path.read_bytes()
    with caplog.at_level(logging.INFO):
        assert cli.main(current_workspace + flags) == 0
    assert before == path.read_bytes() and not list(tmp_path.glob("*.sqlite-*"))
    assert "private-id" not in caplog.text and "output=stdout" in caplog.text
    out = capsys.readouterr().out
    if not flags or flags[0] != "--json":
        assert "9 physical pages (10 references)" in out and "outside=2" in out
        assert "all pages: confirmed=2, conditional=1, undetermined=5, incomplete=1" in out
        assert "archived=5, cumulative=not supplied" in out
        assert "private-id" not in out and len(out.splitlines()) == 1
        return
    result = json.loads(out)
    assert result["revision"] == 5 and result["archive_revision"] == 1
    assert result["attendance"] == dict(confirmed=2, conditional=1, incomplete=1, undetermined=3)
    assert result["coverage"] == dict(confirmed=2, conditional=1, incomplete=1, undetermined=5)
    assert result["activity_by_state"]["EXCLUDED"]["undetermined_without_events"] == 1
    assert result["activity_by_state"]["CLOSED_WITH_LIMITATIONS"]["undetermined_without_events"] == 1
    assert result["activity_by_state"]["mixed"]["events"] == 9
    assert result["events"] == 12 and result["by_state"]["mixed"] == dict(confirmed=1)
    assert result["pages_with_gaps"] == 1 and result["outside_attendance"] == 2
    assert [r["reason"] for r in result["items"][:6]] == [
        "ai_review_success", "archive_count_only", "archive_count_changed",
        "archive_count_unavailable", "historical_archived_discrepancy", "printed_repetition_shortfall"]
    assert result["items"][1]["archive_reason"] == "bound_rows"


def test_current_filter_retains_cross_lot_aliases(current_workspace, capsys):
    args = current_workspace + ["--json", "--block", "Other", "--lot", "B",
                                "--employee", "other", "--page", "1", "--sha256", "a" * 64]
    assert cli.main(args) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["pages"] == result["mixed_aliases"] == 1
    assert result["references"] == 2 and result["events"] == 9
    assert result["coverage"] == dict(confirmed=1)
    refs = result["items"][0]["references"]
    assert {r["selected"] for r in refs} == {True, False}
    assert next(r for r in refs if not r["selected"])["residual_gaps"] == {"open": 2}


def test_current_empty_and_invalid_selection(current_workspace, tmp_path, capsys):
    db = sqlite3.connect(tmp_path / ".workspace.sqlite")
    try:
        db.execute("UPDATE explorer_projection SET payload=json_remove(payload,'$.page_state') "
                   "WHERE lot='Other/B/artifacts'")
        db.commit()
    finally:
        db.close()
    args = current_workspace + ["--json", "--page"]
    assert cli.main(args + ["35"]) == 0
    assert json.loads(capsys.readouterr().out)["items"] == []
    assert cli.main(args + ["2"]) == 0
    assert json.loads(capsys.readouterr().out)["invalid_references"] == 0
    assert cli.main(args + ["1", "--block", "Other"]) == 2
    result = json.loads(capsys.readouterr().out)
    assert result["invalid_references"] == result["pages"] == 1
    assert result["references"] == 2


def test_current_cumulative_count_never_proves_unchanged_values(current_workspace, tmp_path, capsys):
    path = tmp_path / "cumulative.csv"
    path.write_text(f"key;eventi\n{'a'*64}-5;1\n")
    args = current_workspace + ["--cumulative", str(path), "--page", "5", "--json"]
    assert cli.main(args) == 0
    item, = json.loads(capsys.readouterr().out)["items"]
    assert (item["coverage"], item["reason"]) == ("conditional", "cumulative_count_only")
    path.write_text(path.read_text() + f"{'a'*64}-5;0\n")
    assert cli.main(args) == 1
    with pytest.raises(SystemExit):
        cli.main(args + ["--output", str(tmp_path / "no")])
    assert not (tmp_path / "no").exists()


def test_current_stalled_partial_snapshot(current_workspace, tmp_path, caplog, capsys, monkeypatch):
    from core.workspace import saved_coverage_current as lookup

    db = sqlite3.connect(tmp_path / ".workspace.sqlite")
    try:
        db.execute("UPDATE explorer_projection SET payload=json_set(payload,'$.events',8) "
                   "WHERE lot='Other/B/artifacts'")
        db.execute("INSERT INTO explorer_projection VALUES('Other','effective','{}','missing')")
        db.commit()
    finally:
        db.close()
    monitor = lookup.progress_operation
    monkeypatch.setattr(lookup, "progress_operation",
                        lambda *a, **kw: monitor(*a, **kw, interval=0.02))
    project = lookup._reference

    def stalled(lot, row):
        if row["page"] == 9:
            time.sleep(0.10)
        return project(lot, row)

    monkeypatch.setattr(lookup, "_reference", stalled)
    with caplog.at_level(logging.INFO):
        assert cli.main(current_workspace) == 2
    assert "heartbeat" in caplog.text and "stato=partial" in caplog.text
    assert "unknown pages=1" in capsys.readouterr().out


def _saved_receipt(db, *, scope=True, modified=None):
    from core.pipeline.fingerprints import fingerprint
    from core.workspace.saved_coverage_receipts import _POLICY, SCOPE_SCHEMA

    lot, ref = "Block/A/artifacts", "doc#p3"
    db.executescript("""
        CREATE TABLE changes(lot,revision,action,detail);
        CREATE TABLE pages(lot,ref,doc);
        CREATE TABLE document_projection(lot,doc,composition_key,projection_key);
        INSERT INTO pages VALUES('Block/A/artifacts','doc#p3','doc');
        INSERT INTO document_projection VALUES('Block/A/artifacts','doc','c','p');
    """)
    binding = dict(sha="a"*64, page=3, lot=lot, ref=ref, projection=["c", "p"])
    proof = dict(kind="archive", status="ok", reading="c"*64, artifact="d"*64, receipt="b"*64)
    if modified == "stale":
        binding["projection"][1] = "stale"
    if modified == "partial":
        proof["status"] = "partial"
    decision = dict(schema=_POLICY, revision=2, target="READY", binding=binding, proof=proof)
    key = f"{_POLICY}:{fingerprint([lot, 'doc'])}:{fingerprint(ref)}"
    db.execute("INSERT INTO metadata VALUES(?,?)", (key, json.dumps(decision)))
    digest = fingerprint(decision)
    action = "accept_saved_reading_state"
    if modified != "missing_journal":
        db.execute("INSERT INTO changes VALUES(?,?,?,?)",
                   (lot, 2, action, json.dumps(dict(decisions=[digest]))))
    entry = dict(source=action, status="ok", digest="f"*64 if modified == "digest" else digest)
    db.execute("UPDATE explorer_projection SET payload=json_set(payload,'$.review_evidence',json(?)) "
               "WHERE lot=? AND ref=?", (json.dumps([entry]), lot, ref))
    if scope:
        receipt = dict(schema=SCOPE_SCHEMA, contract="period-position-v1", scope="whole_source_page",
                       page_no=3, page_ref=ref, source_digest="a"*64, reading_sha=proof["reading"],
                       assignment_artifact_sha256="b"*64, response_artifact_sha256="f"*64,
                       response_complete=True, explicit_limit=modified == "limited")
        key = f"{SCOPE_SCHEMA}:source:{fingerprint(receipt)}"
        db.execute("INSERT INTO metadata VALUES(?,?)", (key, json.dumps(receipt)))


@pytest.mark.parametrize("case", ["whole", "limited", "no_scope", "digest", "partial", "stale", "missing_journal"])
def test_archived_review_requires_bound_full_scope(current_workspace, tmp_path, capsys, case):
    db = sqlite3.connect(tmp_path / ".workspace.sqlite")
    try:
        _saved_receipt(db, scope=case != "no_scope", modified=case)
        db.commit()
    finally:
        db.close()
    assert cli.main(current_workspace + ["--page", "3", "--json"]) == 0
    item, = json.loads(capsys.readouterr().out)["items"]
    assert item["coverage"] == ("confirmed" if case == "whole" else "undetermined")
    assert item["references"][0]["archived_review"] == (
        "ai_archive_success" if case == "whole" else
        "ai_archive_scope_unproven" if case in {"limited", "no_scope"} else "ai_archive_binding_unproven")


def _stage_review(db, *, page=3, revision=3, active=0, issue=None, lot="Block/A/artifacts"):
    from hashlib import sha256
    from core.pipeline.fingerprints import fingerprint

    db.execute("CREATE TABLE IF NOT EXISTS changes(lot,revision INTEGER PRIMARY KEY,action,detail)")
    db.execute("CREATE TABLE IF NOT EXISTS sources(id TEXT PRIMARY KEY,lot,ref,kind,payload,active)")
    ref = "wrong" if issue == "alias" else f"doc#p{page}"
    digest = ("b" if issue == "document" else "a") * 64
    run = f"synthetic-{revision}"
    lines = ["2020-03-01 E0000", "2020-03-01 E0000", "2020-03-01 U2400"]
    events = [dict(type="event", date="2020-03-01", day=1, direction=line[11],
                   time=line[12:14] + ":" + line[14:]) for line in reversed(lines)]
    if issue == "empty":
        lines, events = [], []
    elif issue == "lost_repeat":
        events.pop()
    elif issue == "bad_time":
        events[0]["time"], lines[-1] = "24:01", "2020-03-01 U2401"
    elif issue == "day":
        events[0]["day"] = 2
    meta = dict(scope="whole_source_page", assignment="synthetic", pilot_id=f"P{page}", page_no=page,
                whole_page_success=issue != "unsuccessful", prior_revision=1,
                before_events_sha256="b"*64, reading_sha256=sha256("\n".join(lines).encode()).hexdigest(),
                limit="cut" if issue == "limit" else None, note="private-note")
    reading = dict(page_ref=ref, source_digest=digest, revision="parsed",
                   status="partial" if issue == "partial" else "ok", observations=events, metadata=meta)
    body = dict(schema="nursind.observations.v2", source=dict(type="ai", agent="reader", run_id=run),
                pages=[reading] * (2 if issue == "multiple" else 1))
    ident = fingerprint([lot, ref, "ai", body])
    receipt = dict(schema="nursind.review_receipt.v1", source_id=ident, reading_sha=fingerprint(reading),
                   page_key=f"{digest}-{page}", assignment=run, scope="whole_source_page",
                   status="ok", verified_by="coordinator", prior_revision=1)
    if issue in receipt:
        receipt[issue] = "invalid"
    if issue == "altered":
        body["source"]["agent"] = "changed"
    detail = dict(sources=[ident] if issue != "sources" else [], review_scope=receipt)
    if issue == "unattested":
        detail.pop("review_scope")
    db.execute("INSERT INTO sources VALUES(?,?,?,?,?,?)",
               (ident, lot, ref, "review" if issue == "kind" else "ai", json.dumps(body), active))
    db.execute("INSERT INTO changes VALUES(?,?,?,?)",
               ("other" if issue == "lot" else lot, revision, "import_ai" if issue == "action" else "stage_ai",
                "{" if issue == "malformed" else json.dumps(detail)))


@pytest.mark.parametrize("issue", [
    "unattested", "verified_by", "schema", "status", "scope", "partial", "limit", "unsuccessful",
    "assignment", "prior_revision", "page_key", "sources", "reading_sha", "source_id", "altered",
    "multiple", "lot", "alias", "document", "kind", "action", "malformed", "bad_time", "day",
    "lost_repeat", "future", "out_of_order",
])
def test_unproven_staged_reading_keeps_prior_result(current_workspace, tmp_path, capsys, issue):
    db = sqlite3.connect(tmp_path / ".workspace.sqlite")
    try:
        _stage_review(db, issue=issue, revision={"future": 6, "out_of_order": 1}.get(issue, 3))
        db.commit()
    finally:
        db.close()
    assert cli.main(current_workspace + ["--json", "--page", "3"]) == 0
    item, = json.loads(capsys.readouterr().out)["items"]
    assert (item["coverage"], item["reason"]) == ("undetermined", "archive_count_changed")


def test_attested_readings_preserve_prior_proofs_and_aliases(current_workspace, tmp_path, capsys, caplog):
    path = tmp_path / ".workspace.sqlite"
    db = sqlite3.connect(path)
    try:
        _stage_review(db, page=1, revision=2, lot="Other/B/artifacts")
        _stage_review(db, page=2, revision=3, issue="empty")
        _stage_review(db, page=3, revision=4, active=1)
        _stage_review(db, page=7, revision=5)
        db.commit()
    finally:
        db.close()
    before = path.read_bytes()
    with caplog.at_level(logging.INFO):
        assert cli.main(current_workspace + ["--json"]) == 0
    out = capsys.readouterr().out
    assert before == path.read_bytes() and "private-note" not in out + caplog.text
    result = json.loads(out)
    assert result["attendance_reasons"]["confirmed"] == dict(
        ai_review_success=1, independent_whole_page=1, ai_review_receipt=2)
    assert result["attendance_events"] == 12 and result["attendance_with_gaps"] == 1
    refs = result["items"][0]["references"]
    assert [r["lot"] for r in refs if r.get("review_receipt")] == ["Other/B/artifacts"]
    assert "verified aliases=4" in caplog.text


@pytest.fixture
def snapshot(current_workspace, tmp_path):
    from core.pipeline.fingerprints import file_digest

    db = sqlite3.connect(tmp_path / ".workspace.sqlite")
    try:
        db.execute("UPDATE explorer_projection SET payload=json_set(payload,'$.page_state','REVIEW_REQUIRED',"
                   "'$.page_state_reason','operational_gap') WHERE lot='Other/B/artifacts'")
        db.commit()
    finally:
        db.close()
    csv = tmp_path / "cumulative.csv"
    csv.write_text(f"key;eventi\n{'a'*64}-5;1\n")
    (tmp_path / "impronte.json").write_text(json.dumps({"sha256": {csv.name: file_digest(csv)}}))
    path = tmp_path / "recovery/ULTIMA_RUN.md"
    archive = path.parent / "accepted/pages.csv"
    archive.write_text(archive.read_text().replace(";bound_rows;\n", ";bound_rows;0\n"))
    return current_workspace + ["--cumulative", str(csv), "--update-summary"], path


@pytest.mark.parametrize("kind", ["match", "partial", "alias", "provenance", "proposal", "invalid", "empty"])
def test_native_text_counts_only_nonempty_eligible_current_matches(
        snapshot, tmp_path, caplog, capsys, monkeypatch, kind):
    from contextlib import closing
    from core.pipeline.fingerprints import file_digest
    from core.workspace import saved_coverage_audit as audit

    args, report = snapshot
    lookup = args[:-1]
    with pytest.raises(SystemExit):
        cli.main(lookup + ["--native-text", "--simulate-native-population"])
    path = tmp_path / ".workspace.sqlite"
    key = "a"*64 + "-12"
    n = 0 if kind == "empty" else 1
    with closing(sqlite3.connect(path)) as db:
        lot, stage, raw, _ = db.execute("SELECT * FROM explorer_projection WHERE ref='doc#p5'").fetchone()
        row = dict(json.loads(raw), page=12, events=n, review_status="partial" if kind == "partial" else "not_reviewed")
        for owner in ([lot, "Other"] if kind == "alias" else [lot]):
            db.execute("INSERT INTO explorer_projection VALUES(?,?,?,?)", (owner, stage, json.dumps(row), "doc#p12"))
        db.commit()
    before = path.read_bytes()
    index = tmp_path / "cumulative.csv"
    index.write_text(index.read_text() + f"{key};{n}\n")
    assert cli.main(lookup + ["--native-text"]) != 0
    (tmp_path / "impronte.json").write_text(json.dumps({"sha256": {index.name: file_digest(index)}}))
    eligible = kind not in {"alias", "partial", "empty"}

    def projection(db, keys):
        assert db.execute("PRAGMA query_only").fetchone()[0] == 1
        assert list(keys) == ([key] if eligible else [])
        return {key: ["synthetic"]}

    def score(db, item, aliases, *, require_native):
        assert require_native and eligible and aliases == ["synthetic"]
        if kind == "invalid":
            return dict(status="invalid", reason="unbound_event")
        if kind == "provenance":
            return dict(status="hold", reason="native_provenance")
        if kind == "proposal":
            return dict(status="proposal", changes=[{"action": "date"}])
        return dict(status="text_match", changes=[], occurrences=1)

    monkeypatch.setattr(audit.io, "projection", projection)
    monkeypatch.setattr(audit, "_population_case", score)
    capsys.readouterr()
    if kind == "invalid":
        assert cli.main(args + ["--native-text"]) != 0
        assert not report.exists()
        return
    with caplog.at_level("INFO"):
        assert cli.main(args + ["--native-text"]) == 0
    assert "Coverage | native text" in caplog.text
    count = int(kind == "match")
    line = capsys.readouterr().out
    assert f"Native text matches={count}" in line and key not in line
    assert cli.main(lookup + ["--native-text", "--verbose", "--json"]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["native_text"]["confirmed"] == count
    assert result["attendance"]["confirmed"] == 2 + count
    assert result["attendance"]["conditional"] == 4 - count
    item, = [i for i in result["items"] if i["key"] == key]
    assert item["reason"] == ("native_text_match" if count else "cumulative_count_only")
    saved = report.read_bytes()
    assert f"Riscontro puntuale sul testo nativo · {count}" in saved.decode()
    assert cli.main(args) != 0
    assert report.read_bytes() == saved and path.read_bytes() == before


def test_two_attestations_count_one_page_in_summary(snapshot, tmp_path):
    args, path = snapshot
    db = sqlite3.connect(tmp_path / ".workspace.sqlite")
    try:
        _stage_review(db, revision=2)
        _stage_review(db, revision=3)
        db.commit()
    finally:
        db.close()
    assert cli.main(args) == 0
    report = path.read_text(encoding="utf-8")
    assert "| **Totale presenze** | 3 | 3 | 0 | 1 | 7 |" in report
    assert "Letture integrali attestate dal coordinatore nel Workspace · 1" in report
    assert "private-note" not in report and "synthetic" not in report


def test_operational_classification_cannot_override_or_replace_whole_page_evidence(snapshot, tmp_path, capsys):
    from contextlib import closing

    args, report = snapshot
    path = tmp_path / ".workspace.sqlite"
    with closing(sqlite3.connect(path)) as db:
        db.execute("""UPDATE explorer_projection SET payload=json_set(payload,
            '$.review_status','ok', '$.residual_gaps',json('[{"reason":"open"}]')) WHERE ref='doc#p8'""")
        db.execute("""UPDATE explorer_projection SET payload=json_set(payload,
            '$.coverage_basis','independent_whole_page', '$.independent_coverage_confirmed',json('true'),
            '$.events',3) WHERE ref='doc#p9'""")
        db.commit()
    before = path.read_bytes()
    assert cli.main(args + ["--json"]) == 0
    outcome = json.loads(capsys.readouterr().out)
    assert outcome["coverage"]["confirmed"] == 4 and outcome["attendance"]["confirmed"] == 2
    assert outcome["coverage_reasons"]["confirmed"] == {"ai_review_success": 2, "independent_whole_page": 2}
    assert outcome["attendance_reasons"]["confirmed"] == {"ai_review_success": 1, "independent_whole_page": 1}
    text = report.read_text(encoding="utf-8")
    assert "| EXCLUDED | 1 | 0 | 0 | 0 | 1 |" in text
    assert "| CLOSED_WITH_LIMITATIONS | 1 | 0 | 0 | 0 | 1 |" in text
    assert "| **Totale pagine fisiche** | 4 | 3 | 1 | 1 | 9 |" in text
    assert "| CLOSED_WITH_LIMITATIONS | 1 | 3 | 0 |" in text
    assert "Revisioni AI attuali riuscite · 2" in text and "Conferme indipendenti · 2" in text
    assert "Pagine con anomalie residue · 2" in text
    assert path.read_bytes() == before


def test_default_project_updates_only_root_recovery(snapshot, tmp_path, monkeypatch):
    args, report = snapshot
    runs = tmp_path / "runs"
    runs.mkdir()
    (tmp_path / ".workspace.sqlite").rename(runs / ".workspace.sqlite")
    monkeypatch.chdir(tmp_path)
    originals = {p: p.read_bytes() for p in (report.parent / "accepted").iterdir()}
    for name in ("CRITERI.md", "PROBLEMI.md"):
        protected = report.parent / name
        protected.write_bytes(b"keep")
        originals[protected] = b"keep"
    assert cli.main(args[2:]) == 0
    assert report.is_file() and "Workspace **5**" in report.read_text(encoding="utf-8")
    assert not (runs / "diagnostics").exists() and not (runs / "recovery").exists()
    assert all(p.read_bytes() == value for p, value in originals.items())


def test_verified_latest_snapshot_replaced_only_on_request(snapshot, capsys):
    args, path = snapshot
    assert cli.main(args[:-1]) == 0 and not path.exists()
    capsys.readouterr()
    assert cli.main(args) == 0
    assert str(path) in capsys.readouterr().out
    text = path.read_text(encoding="utf-8")
    assert "private-id" not in text and "doc#p" not in text and "CRITERI.md" in text
    assert "Workspace **5** · Archivio **1**" in text
    assert "| **Totale pagine fisiche** | 2 | 3 | 3 | 1 | 9 |" in text
    assert "| Quota su tutte le pagine | 22,22% | 33,33% | 33,33% | 11,11% | 100% |" in text
    assert "| **Totale** | 3 | 12 | 2 |" in text
    assert "Nessuna prova attuale · 2" in text
    assert "| **Totale presenze** | 2 | 3 | 1 | 1 | 7 |" in text
    assert "| Quota sulle presenze | 28,57% | 42,86% | 14,29% | 14,29% | 100% |" in text
    assert "ripetizione stampata" in text and "Timbrature Effective" not in text
    path.write_text(text.replace("Workspace **5**", "Workspace **4**"), encoding="utf-8")
    assert cli.main(args + ["--json"]) == 0
    assert json.loads(capsys.readouterr().out)["summary"] == str(path)
    assert "Workspace **5**" in path.read_text(encoding="utf-8")
    assert {p.name for p in path.parent.iterdir()} == {"accepted", "ULTIMA_RUN.md"}


@pytest.mark.parametrize("case", ["partial", "truncated", "newer", "bad_archive", "missing_keys",
                                  "mixed_states", "missing_count", "write_error"])
def test_bad_lookup_preserves_previous_snapshot(snapshot, tmp_path, case, monkeypatch):
    args, path = snapshot
    previous = b"Workspace **9** \xc2\xb7 Archivio **2**" if case == "newer" else b"Workspace **4** \xc2\xb7 Archivio **1**"
    path.write_bytes(previous)
    if case == "truncated":
        (tmp_path / "cumulative.csv").write_text("key;eventi\n")
    if case == "bad_archive":
        (path.parent / "accepted/pages.csv").write_text("key;reason\n")
    if case == "missing_count":
        archive = path.parent / "accepted/pages.csv"
        archive.write_text(archive.read_text().replace(";bound_rows;0\n", ";bound_rows;\n"))
    if case in {"partial", "missing_keys", "mixed_states"}:
        db = sqlite3.connect(tmp_path / ".workspace.sqlite")
        try:
            if case == "partial":
                db.execute("UPDATE explorer_projection SET payload=json_set(payload,'$.events',-1)")
            elif case == "mixed_states":
                db.execute("UPDATE explorer_projection SET payload=json_set(payload,'$.page_state','READY',"
                           "'$.page_state_reason','no_operational_gap') WHERE lot='Other/B/artifacts'")
            else:
                db.execute("DELETE FROM explorer_projection WHERE ref='doc#p3'")
            db.commit()
        finally:
            db.close()
    if case == "write_error":
        def fail(*args):
            raise OSError("test replace failed")

        monkeypatch.setattr("core.workspace.saved_coverage_summary.os.replace", fail)
    assert cli.main(args) == (2 if case == "partial" else 1)
    assert path.read_bytes() == previous and not (path.parent / ".ULTIMA_RUN.md.part").exists()
    for rejected in (args + ["--page", "2"], args[:-3] + ["--update-summary"], args[3:]):
        with pytest.raises(SystemExit):
            cli.main(rejected)
    assert path.read_bytes() == previous


def _sealed_delta(root, *, page=3, issue=None):
    from core.pipeline.fingerprints import file_digest

    def save(path, data):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(data), encoding="utf-8")
        return file_digest(path)

    lot = "Block/A/artifacts"
    ident = "b" * 64
    pid = "AI-" + ident[:12]
    row = dict(id=ident, lot=lot, sha="a"*64, page=page, aliases=[[lot, f"doc#p{page}"]])
    if issue == "alias":
        row["aliases"][0][1] = "incorrect"
    rows = [row, row] if issue == "duplicate" else [row]
    manifest = save(root / "manifest.json", dict(rows=rows))
    receipt = dict(id=ident, page_id=pid, source_sha=row["sha"], page=page,
                   state="RECEIVED", image_sha="d"*64, request_sha="e"*64, response_sha256="f"*64)
    if issue == "state":
        receipt["state"] = "RESERVED"
    if issue == "request":
        receipt["request_sha"] = "missing"
    if issue == "image":
        receipt["image_sha"] = "bad"
    if issue == "identity":
        receipt["source_sha"] = "d"*64
    receipt_sha = save(root / "receipts" / (pid + ".json"), receipt)
    if issue == "receipt":
        receipt["response_sha256"] = "a"*64
    item = dict(receipt=receipt, receipt_sha=receipt_sha, lot=lot, hold=True, prior_seal=True,
                excluded=1, status="partial" if issue == "partial" else "ok",
                regions=["open"] if issue == "open" else [])
    path = root / "index" / "delta.json"
    digest = save(path, dict(manifest_sha=manifest, pages=[item]))
    if issue == "manifest":
        save(root / "manifest.json", dict(rows=[]))
    return ["--whole-page-delta", str(path), "0"*64 if issue == "seal" else digest]


def test_whole_page_delta_admits_unique_complete_readings(snapshot, tmp_path, capsys):
    args, path = snapshot
    one = _sealed_delta(tmp_path / "one")
    two = _sealed_delta(tmp_path / "two", page=4)
    assert cli.main(args + one + two + one + ["--json"]) == 0
    result = json.loads(capsys.readouterr().out)
    assert len(result["whole_page_digests"]) == 2 and result["whole_page_matches"] == 2
    assert result["attendance_reasons"]["confirmed"]["ai_whole_page_delta"] == 2
    before = path.read_bytes()
    assert "Letture integrali di archivio da indici approvati · 2" in before.decode("utf-8")
    assert cli.main(args) == 1 and cli.main(args + one) == 1
    assert path.read_bytes() == before
    assert cli.main(args + two + one) == 0
    with pytest.raises(SystemExit):
        cli.main(one)


@pytest.mark.parametrize("issue", ["partial", "open"])
def test_unfinished_delta_is_not_a_complete_reading(current_workspace, tmp_path, capsys, issue):
    flags = _sealed_delta(tmp_path / "one", issue=issue)
    assert cli.main(current_workspace + flags + ["--json"]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["whole_page_matches"] == 0 and result["attendance"]["confirmed"] == 2


@pytest.mark.parametrize("issue", ["seal", "manifest", "identity", "alias", "duplicate", "receipt",
                                  "state", "request", "image"])
def test_invalid_delta_cannot_replace_report(snapshot, tmp_path, issue):
    args, path = snapshot
    assert cli.main(args) == 0
    before = path.read_bytes()
    flags = _sealed_delta(tmp_path / "one", issue=issue)
    assert cli.main(args + flags) == 1
    assert path.read_bytes() == before


def _comparison(root, case=None):
    import hashlib
    from core.pipeline.fingerprints import file_digest

    def digest(raw):
        return hashlib.sha256(raw).hexdigest()

    campaign = root / "campaign"
    receipts = campaign / "receipts"
    receipts.mkdir(parents=True)
    pid = "AI-" + "c"*12
    scope = dict(model="synthetic", provider="test", revision=2, pages=[c*64 for c in "abdc"])
    if case == "scope":
        scope["pages"][-1] = "e"*64
    (campaign / "scope.json").write_text(json.dumps(scope))
    schema = {"$schema": "test", "type": "object"}
    prompt = "Full page\n" + json.dumps(schema) + "\n"
    (campaign / "prompt-integrale.txt").write_text(prompt, encoding="utf-8")
    receipt = dict(page_id=pid, page=3, index=4, model="synthetic", provider="test",
                   revision=3, source_sha="a"*64, sha256="d"*64, response_sha256="b"*64,
                   state="RECEIVED", ended=1, exit_code=0, masked=False,
                   request_sha256=digest((prompt + pid).encode()), diagnostic_only=True)
    if case == "request":
        receipt["request_sha256"] = "0"*64
    if case == "exit":
        receipt["exit_code"] = 1
    if case == "masked_receipt":
        receipt["masked"] = True
    if case == "index":
        receipt["index"] = 1
    (receipts / (pid + ".json")).write_text(json.dumps(receipt))
    seal = digest(json.dumps(receipt, sort_keys=True).encode() + json.dumps(schema).encode() + b"R5v1")
    row = dict(receipt=seal, page=3, index=4, revision=3, lot="Block/A/artifacts", inventory="ok",
               masked=False, schema_hold=None, partial=False, aliases=[[digest(b"doc#p3"), "a"*64]])
    if case in {"midnight_24", "other_hold"}:
        row["hold"] = case
        del row["partial"]
    if case == "ambiguous_midnight":
        row["hold"] = "midnight_24"
    if case == "partial":
        row["partial"] = True
    if case == "schema":
        row["schema_hold"] = "invalid"
    if case == "masked":
        row["masked"] = True
    if case == "signature":
        row["receipt"] = "1"*64
    if case == "alias":
        row["aliases"][0][0] = "f"*64
    if case == "lot":
        row["lot"] = "Other/B/artifacts"
    path = root / "comparison.json"
    path.write_text(json.dumps({pid: row}))
    return ["--whole-page-comparison", str(path), file_digest(path), str(campaign)]


@pytest.mark.parametrize("case", [None, "midnight_24", "other_hold", "ambiguous_midnight",
                                  "partial", "masked", "schema"])
def test_comparison_counts_only_full_pages(snapshot, tmp_path, capsys, case):
    args, path = snapshot
    flags = _comparison(tmp_path / "approval", case)
    assert cli.main(args + flags + flags + ["--json"]) == 0
    result = json.loads(capsys.readouterr().out)
    admitted = int(case in (None, "midnight_24"))
    assert result["comparison_matches"] == admitted
    assert result["attendance_reasons"]["confirmed"].get("ai_whole_page_comparison", 0) == admitted
    assert ("24:00" in path.read_text(encoding="utf-8")) == (case == "midnight_24")


@pytest.mark.parametrize("case", ["signature", "lot", "alias", "scope", "request",
                                  "masked_receipt", "exit", "index"])
def test_comparison_identity_errors_preserve_report(snapshot, tmp_path, case):
    args, path = snapshot
    flags = _comparison(tmp_path / "broken", case)
    assert cli.main(args) == 0
    before = path.read_bytes()
    assert cli.main(args + flags) == 1 and path.read_bytes() == before


def test_comparison_overlap_and_retention(snapshot, tmp_path, capsys):
    args, path = snapshot
    delta = _sealed_delta(tmp_path / "delta")
    comparison = _comparison(tmp_path / "comparison")
    assert cli.main(args + delta + comparison + ["--json"]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["attendance"]["confirmed"] == 3
    before = path.read_bytes()
    assert cli.main(args + delta) == 1 and cli.main(args + comparison) == 1
    assert path.read_bytes() == before
    with pytest.raises(SystemExit):
        cli.main(comparison)


def _native_fixture(*lines):
    words = []
    for line, row in enumerate(lines):
        for x, text in row:
            words.append(dict(word_index=len(words), line_id=f"L{line}", text=text,
                              x0=x, x1=x + len(text), y0=line * 10, y1=line * 10 + 7))
    return dict(page_record=dict(page_year=2024, page_month=1, year_month_source="text"),
                geometry=dict(layout_revision="layout"),
                integration_context=dict(period="2024-01", spatial_context=dict(words=words)))


def _native_event(word, day, sign, clock):
    return dict(id=f"id{word}", value=dict(event_ts=f"2024-01-{day:02d}T{clock}:00",
                                           event_kind=sign, event_time_hhmm=clock),
                anchor=dict(method="tokens", layout_revision="layout", word_indices=[word]))


def _accounting_lines():
    def columns(xs, text):
        return list(zip(xs, text.split(), strict=True))

    return [
        columns([0, 10, 20, 33, 38, 48, 62, 165, 180, 195],
                "Ultimo calcolo effettuato il giorno 05/02/2024 12:00:00 130:00 06:12 17:03"),
        columns([0, 10, 20, 30, 40, 50, 70, 85, 100, 115, 130, 145, 162, 175, 185],
                "Ferie Spettant Fruito Decurtat Residuo Straordinario Diu Nof Nef Tot "
                "Riepilogo Totalizzatori Mese Progr. Mensile"),
        columns([0, 10, 20, 40, 50, 59, 70, 85, 115, 125, 130, 140, 145, 151, 165, 180, 188, 200, 205],
                "Congedo ordinario 12.0 10.0 Straord Pagato 2:10 1:15 3:25 + Residuo ore "
                "anni precedenti 16:43 Saldo Comparto - Stampa"),
        columns([0, 10, 22, 30, 40, 52, 70, 85], "Orari PD: 123 - Orario: 456(08.00 16.00 (789))"),
        columns([0, 14, 29, 46, 60], "Causali: 5012 Formazione; 1011 Recupero"),
    ]


@pytest.mark.parametrize("word,replacement", [
    ("Ultimo", "Saldo"), ("05/02/2024", "31/02/2024"), ("Fruito", "Ore"),
    ("Tot", "U"), ("3:25", "3:27"), ("3:25", "E0325"), ("2:10", "210"),
    ("456(08.00", "456(88.00"), ("Causali:", "Orari:"), ("1011", "U1011"),
])
def test_alias_accounting_requires_bound_columns_labels_and_sums(word, replacement):
    from core.workspace.saved_coverage import native_proposals

    page = _alias_detail("alias", "1"*64, "ledger")
    events = page["entities"]

    def cells():
        return native_proposals(page, events, verify_bound=True, alias_totals=True)

    assert native_proposals(page, events, verify_bound=True)["reason"] == "unbound_column_clock"
    assert native_proposals(page, events, verify_bound=True, whole_month=True)["status"] == "text_match"
    assert cells()["status"] == "text_match"
    assert native_proposals(page, events, alias_totals=True)["status"] == "hold"
    target, = [w for w in page["integration_context"]["spatial_context"]["words"] if w["text"] == word]
    target["text"] = replacement
    assert cells()["status"] == "hold"


def test_alias_accounting_preserves_the_punch_inventory():
    from core.workspace.saved_coverage import native_proposals

    page = _alias_detail("alias", "1"*64, "ledger")
    words = page["integration_context"]["spatial_context"]["words"]

    def held():
        assert native_proposals(page, page["entities"], verify_bound=True, alias_totals=True)["status"] == "hold"

    amount = next(w for w in words if w["text"] == "3:25")
    amount["x0"] -= 10
    amount["x1"] -= 10
    held()
    amount["x0"] += 10
    amount["x1"] += 10
    for text in ("930", "E", "U1415", "14:15"):
        words.append(dict(words[-1], text=text, word_index=len(words), line_id="loose", y0=400, y1=407))
        held()
        words.pop()
    words[4]["text"] = "07:17"
    held()


def _alias_detail(ref, sha, case):
    from core.pipeline.fingerprints import fingerprint

    rows = [[(0, "GG"), (30, "Ent"), (60, "Usc")]]
    for day in range(1, 31 if case == "partial" else 32):
        weekday = ("Lu", "Ma", "Me", "Gi", "Ve", "Sa", "Do")[(day - 1) % 7]
        rows.append([(0, f"{weekday}{day:02d}")])
    rows[1].append((30, "07:15"))
    if case == "ledger":
        rows[0][-1] = (110, "Usc")
        rows.extend(_accounting_lines())
    if case == "footer":
        rows.extend([[(0, "Riepilogo")], [(0, "Ferie"), (10, "Residuo"), (22, "Riepilogo")],
                     [(0, "Saldo"), (10, "Ore"), (60, "14:15")]])
    page = _native_fixture(*rows)
    layout = page["integration_context"]["spatial_context"]
    layout.update(width=220 if case == "ledger" else 100, height=500, page_no=1, lines=[
        dict(line_id=f"L{i}", word_indices=[w["word_index"] for w in layout["words"] if w["line_id"] == f"L{i}"])
        for i in range(len(rows))])
    if case == "layout":
        layout["words"][4]["x0"] += 1
    rev = fingerprint(layout)
    source = dict(page_no=1, page_ref=ref, source_digest=sha)
    page["page_record"].update(source, extraction_method="native")
    page["integration_context"]["page"] = source
    page["geometry"].update(layout_revision=rev, width=layout["width"], height=500)
    page["diagnostics"] = dict(signals={"native_text": case != "provenance"}, layout_revision=rev)
    event = _native_event(3 if case == "anchor" else 4, 1, "E", "07:16" if case == "clock" else "07:15")
    event.update(type="event", page_ref=ref, id=ref)
    event["anchor"]["layout_revision"] = rev
    return dict(page, page_ref=ref, entities=[event])


def _numbered_rows(leave=False):
    totals = [[(0, "Totali"), (120, "151:00"), (150, "150:00"), (180, "01:00")]]
    if leave:
        labels = ["Fest.soppresse spettanti", "Fest.soppresse residue",
                  "Ferie anno precedente spettanti", "Ferie anno precedente residue",
                  "Ferie anno in corso spettanti", "Ferie anno in corso residue",
                  "Ferie anni precedenti residue", "Ferie totali fruite", "Ferie totali residue"]
        fields = [f"{1+4*i} {label} {count}" for i, (label, count) in enumerate(
            zip(labels, (2, 1, 4, 2, 8, 7, 0, -4, 10), strict=True))]
    else:
        fields = [
            "1 Fest.soppresse spettanti 4", "2 Fest.soppresse residue 2", "3 PD turno 0", "4 + fatto mese 151:00",
            "9 Congedo ordinario spettante 20", "10 Congedo ordinario residuo 10", "7 PD ore 00:00", "8 - dovuto 150:00",
            "5 Ferie AP spettanti 3", "6 Ferie AP residue 1", "11 + Repe maturata 00:00", "12 = Saldo mese 01:00",
            "13 Ferie AAPP spettanti 0", "14 Ferie AAPP residue 0", "15 - Repe pagata 00:00",
            "16 + Saldo mese precedente 02:00", "17 Ferie RX spettanti 0", "18 Ferie RX residue 0",
            "19 Ind. festiva 1", "20 - Straordinario pagato 00:00", "21 Ferie anestesiologiche spettanti 0",
            "22 Ferie anestesiologiche residue 0", "23 Ind.notturna 00:00", "24 Compensazione 00:00",
            "25 + Permesso motivi personali 03:00", "26 + Residuo ore anni precedenti 11:00",
            "27 + Permesso visite mediche 02:00", "42 Ind. di turno Art.106-co2-CCNL 2019- 5",
            "43 Ind. di operat. Art.107-co2 5.00E 5", "45 Ind. di PS Art.107-co4 (2019-21) 2",
            "46 Indennita festiva CCNL 02/11/2022 03:00", "28 = Saldo definitivo 03:00",
        ]
    for i, field in enumerate(fields):
        column = 0 if leave else i % 4
        if not column:
            totals.append([])
        code, *words, value = field.split()
        origin = column * 80 + 10
        totals[-1].append((origin - len(code), code))
        x = origin + 2
        for word in words:
            totals[-1].append((x, word))
            x += len(word) + 2
        totals[-1].append((origin + 70 - len(value), value))
        if leave:
            totals[-1].append((140, "Ore"))
    return totals + [[(0, "Stampa"), (120, "01/02/2024"), (140, "09:15:00")]]


def _note_page(clock="E07:15", label="Ferie (1000)", *, leave=False):
    header = [(0, "Giorno" if label else "GG"), (20, "Timbrature"), (110, "Mensa")]
    rows = [header]
    for day in range(1, 32):
        weekday = ("Lu", "Ma", "Me", "Gi", "Ve", "Sa", "Do")[(day - 1) % 7]
        rows.append([(0, f"{weekday}{day:02d}")])
    rows[1].append((20, clock))
    if label:
        x = 21
        for word in label.split():
            rows[2].append((x, word))
            x += len(word) + 2
        rows.extend(_numbered_rows(leave))
    page = _native_fixture(*rows)
    layout = page["integration_context"]["spatial_context"]
    layout.update(width=360, height=500, page_no=1, lines=[
        dict(line_id=f"L{i}", word_indices=[w["word_index"] for w in layout["words"] if w["line_id"] == f"L{i}"])
        for i in range(len(rows))])
    return page


@pytest.mark.parametrize("clock,ok", [
    ("E0715-STRCV", True), ("e0715-DIMEN", False), ("e07:15[12]-EE", True),
    ("u07:15[12]-UU", False), ("e07:15[12]-UU", False), ("0715-STRCV", False),
    ("E0715-ABC", False), ("E0715-STRCVU0800", False), ("E0715-DIMEN-830", False),
])
def test_native_signed_annotations_keep_word_and_direction(clock, ok):
    from core.workspace.saved_coverage import native_proposals

    page = _note_page(clock, None)
    events = [_native_event(4, 1, "E", "07:15")]
    before = json.dumps(page)
    for flags in ({}, dict(verify_bound=True), dict(printed_labels=True, verify_bound=True)):
        assert native_proposals(page, events, **flags)["status"] == "hold"
    score = native_proposals(page, events, verify_bound=True, whole_month=True, printed_labels=True)
    assert (score["status"] == "text_match") is ok and json.dumps(page) == before
    assert native_proposals(page, [], verify_bound=True, whole_month=True, printed_labels=True)["status"] == "hold"


@pytest.mark.parametrize("leave", [False, True])
@pytest.mark.parametrize("label,ok", [
    ("Ferie (1000)", True), ("Malattia 100% (1500)", True), ("Infortunio (1510)", True),
    ("Ferie (1001)", False), ("Ferie (101)", False), ("Ferie (3456)", False),
    ("Ferie (1000) 08:15", False), ("Ferie U (1000)", False), ("Motivo (1000)", False),
])
def test_native_leave_labels_require_full_calendar_and_form(label, ok, leave):
    from core.workspace.saved_coverage import native_proposals

    page = _note_page(label=label, leave=leave)
    events = [_native_event(4, 1, "E", "07:15")]
    flags = dict(whole_month=True, verify_bound=True, printed_labels=True)
    assert (native_proposals(page, events, **flags)["status"] == "text_match") is ok
    words = page["integration_context"]["spatial_context"]["words"]
    words[6]["x0"] += 1
    assert native_proposals(page, events, **flags)["status"] == "hold"
    words[6]["x0"] -= 1
    words[-3]["text"] = "U08:15"
    assert native_proposals(page, events, **flags)["status"] == "hold"


@pytest.mark.parametrize("word,alteration", [
    ("25", "26"), ("personali", "830"), ("5.00E", "5.01E"), ("Totali", "Residuo"),
    ("20", "E0715"), ("151:00", "151:01"), ("02:00", "02:01"), ("Stampa", "0715"),
    ("03:00", "shift"), ("Permesso", "x"), ("11:00", "E11:00"), ("01/02/2024", "31/02/2024"),
])
def test_native_numbered_statement_rejects_unbound_values(word, alteration):
    from core.workspace.saved_coverage import native_proposals

    page = _note_page()
    events = [_native_event(4, 1, "E", "07:15")]
    flags = dict(whole_month=True, verify_bound=True, printed_labels=True)
    words = page["integration_context"]["spatial_context"]["words"]
    field = next(w for w in words if w["text"] == word
                 and (word == "Totali" or int(w["line_id"][1:]) > 32))
    assert native_proposals(page, events, **flags)["status"] == "text_match"
    if alteration == "shift":
        field["x1"] += 1
    else:
        field["text"] = alteration
    assert native_proposals(page, events, **flags)["status"] == "hold"


@pytest.mark.parametrize("guard", ["clear", "archive", "old_mode", "history", "source", "manual", "state"])
def test_native_single_notes_require_eligibility(guard):
    from contextlib import closing
    import zlib
    from core.pipeline.fingerprints import fingerprint
    from core.workspace.saved_coverage_audit import _population_case

    page = _alias_detail("p", "a"*64, "match")
    layout = _note_page("E0715-STRCV", None)["integration_context"]["spatial_context"]
    page["integration_context"]["spatial_context"] = layout
    revision = fingerprint(layout)
    page["geometry"].update(width=layout["width"], layout_revision=revision)
    page["diagnostics"].update(layout_revision=revision)
    event, = page["entities"]
    event["anchor"]["layout_revision"] = revision
    state = "EXCLUDED" if guard == "state" else "READY"
    row = dict(page_state=state, events=1, employee_id="person", history_scope="unknown",
               review_status="not_reviewed", review_history_present=guard == "history",
               source_sha256="a"*64, page=1, manual_closed=guard == "manual")
    item = dict(events=1, native_bound=True, state=state, archived=guard == "archive", references=[dict(lot="A")])
    if guard != "old_mode":
        item["expected"] = {("A", "p")}
    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript("""CREATE TABLE detail_projection(lot,ref,payload);
                            CREATE TABLE ready_projection(lot,ref,entity_id,payload);
                            CREATE TABLE sources(lot,ref,active);""")
        db.execute("INSERT INTO detail_projection VALUES('A','p',?)",
                   (zlib.compress(json.dumps(dict(page=page)).encode()),))
        db.execute("INSERT INTO ready_projection VALUES('A','p','p',?)", (json.dumps(event["value"]),))
        if guard == "source":
            db.execute("INSERT INTO sources VALUES('A','p',0)")
        db.execute("PRAGMA query_only=ON")
        score = _population_case(db, item, [(("A", "p"), row)], require_native=True)
    assert score["status"] == ("text_match" if guard == "clear" else "hold")


@pytest.mark.parametrize("second,outcome", [("same", "confirmed"), ("wrong", "different_evidence")])
def test_numbered_statement_requires_identical_notes_on_every_alias(second, outcome):
    from contextlib import closing
    import zlib
    from core.pipeline.fingerprints import fingerprint
    from core.workspace.saved_coverage_audit import _alias_outcome

    aliases = []
    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript("""CREATE TABLE detail_projection(lot,ref,payload);
                            CREATE TABLE ready_projection(lot,ref,entity_id,payload);""")
        for ref in ("a", "b"):
            page = _alias_detail(ref, "a"*64, "match")
            label = "Ferie (1001)" if ref == "b" and second == "wrong" else "Ferie (1000)"
            layout = _note_page(label=label)["integration_context"]["spatial_context"]
            page["integration_context"]["spatial_context"] = layout
            revision = fingerprint(layout)
            page["geometry"].update(width=layout["width"], layout_revision=revision)
            page["diagnostics"].update(layout_revision=revision)
            event, = page["entities"]
            event["anchor"]["layout_revision"] = revision
            db.execute("INSERT INTO detail_projection VALUES('A',?,?)",
                       (ref, zlib.compress(json.dumps(dict(page=page)).encode())))
            db.execute("INSERT INTO ready_projection VALUES('A',?,?,?)", (ref, ref, json.dumps(event["value"])))
            aliases.append((("A", ref), dict(page_state="READY", events=1, source_sha256="a"*64, page=1)))
        db.execute("PRAGMA query_only=ON")
        item = dict(events=1, state="READY", references=[dict(lot="A")]*2)
        assert _alias_outcome(db, item, aliases) == outcome


def test_native_alias_candidates_preserve_existing_evidence_and_exclusions():
    from core.workspace.saved_coverage_current import _alias_candidates

    ref = dict(events=1, state="READY", review_status="not_reviewed", independent=False, coverage_reason=None)
    keys = ("eligible", "single", "archived", "delta", "compared", "zero", "no_prior", "changed", "attested")
    pages = {k: [ref, ref] for k in keys}
    pages.update(single=[ref], zero=[dict(ref, events=0)] * 2, changed=[ref, dict(ref, events=2)],
                 attested=[ref, dict(ref, review_receipt=True)])
    prior = {k: 1 for k in keys if k != "no_prior"}
    prior["zero"] = 0
    cases = _alias_candidates(pages, {"eligible": set()}, {"archived"}, prior, {"delta"}, {"compared"})
    assert list(dict(cases)) == ["eligible"]


def test_native_aliases_require_both_proofs_on_every_reference(snapshot, tmp_path, caplog, capsys, monkeypatch):
    from contextlib import closing
    import zlib
    from core.pipeline import progress
    from core.pipeline.fingerprints import file_digest
    from core.workspace import saved_coverage_audit as audit

    args, report = snapshot
    lookup = args[:-1]
    enabled = lookup + ["--native-aliases"]
    with pytest.raises(SystemExit):
        cli.main(enabled + ["--simulate-native-population"])
    with pytest.raises(SystemExit):
        cli.main(["--current", "--native-aliases"])
    capsys.readouterr()
    path = tmp_path / ".workspace.sqlite"
    index = tmp_path / "cumulative.csv"
    register = tmp_path / "recovery/REVISIONI.csv"
    register.write_text("chiave\n" + "c"*64 + "-9\n")
    cases = {"b": "match", "c": "protected", "d": "footer", "e": "partial", "f": "anchor",
             "1": "layout", "2": "clock", "3": "provenance", "4": "ledger"}
    with closing(sqlite3.connect(path)) as db:
        db.executescript("""
            CREATE TABLE sources(lot,ref);
            CREATE TABLE documents(lot,id,payload);
            CREATE TABLE pages(lot,ref,doc,number);
            CREATE TABLE detail_projection(lot,ref,payload);
            CREATE TABLE ready_projection(lot,ref,entity_id,payload);
        """)
        lot, stage, raw, _ = db.execute("SELECT * FROM explorer_projection WHERE ref='doc#p5'").fetchone()
        for digit, case in cases.items():
            sha = digit * 64
            for n in range(2):
                ref = f"{digit}{n}"
                row = dict(json.loads(raw), ref=ref, source_sha256=sha, page=1,
                           history_scope="unknown", review_history_present=False)
                db.execute("INSERT INTO documents VALUES(?,?,?)", (lot, ref, json.dumps(dict(source_digest=sha))))
                db.execute("INSERT INTO pages VALUES(?,?,?,1)", (lot, ref, ref))
                db.execute("INSERT INTO explorer_projection VALUES(?,?,?,?)", (lot, stage, json.dumps(row), ref))
                if case == "protected":
                    continue  # Any attempted detail read will fail.
                page = _alias_detail(ref, sha, case if n or case in {"partial", "footer", "ledger"} else "match")
                payload = zlib.compress(json.dumps(dict(page=page)).encode())
                db.execute("INSERT INTO detail_projection VALUES(?,?,?)", (lot, ref, payload))
                value = json.dumps(page["entities"][0]["value"])
                db.execute("INSERT INTO ready_projection VALUES(?,?,?,?)", (lot, ref, ref, value))
        db.commit()
    index.write_text(index.read_text() + "".join(f"{d*64}-1;1\n" for d in cases))
    (tmp_path / "impronte.json").write_text(json.dumps({"sha256": {index.name: file_digest(index)}}))
    before = path.read_bytes()
    assert cli.main(lookup + ["--json"]) == 0
    base = json.loads(capsys.readouterr().out)
    assert "native_aliases" not in base
    for extra in ([], ["--verbose"]):
        assert cli.main(enabled + extra) == 0
        out = capsys.readouterr().out
        assert "Native aliases=2/8, held=1, month-only (not confirmed)=1" in out and "b"*64 not in out
    operation, score = progress.progress_operation, audit._alias_outcome
    with monkeypatch.context() as patch, caplog.at_level(logging.INFO):
        patch.setattr(progress, "progress_operation", lambda *a, **k: operation(*a, interval=0.02, **k))

        def stalled(*a):
            time.sleep(0.06)
            return score(*a)

        patch.setattr(audit, "_alias_outcome", stalled)
        assert cli.main(enabled + ["--json", "--native-text"]) == 0
    logs = [r.message for r in caplog.records if "Coverage | native aliases" in r.message]
    assert any("heartbeat" in line for line in logs) and any("checked=8" in line for line in logs)
    data = json.loads(capsys.readouterr().out)
    assert data["native_aliases"] == dict(
        scope=9, checked=8, held=1, references=16, confirmed=2, events=2, month_only=1,
        outcomes=dict(confirmed=2, review_register=1, cells_only=1, month_only=1,
                      different_evidence=3, unverified=1))
    assert data["coverage"]["confirmed"] == base["coverage"]["confirmed"] + 2
    assert data["events"] == base["events"]
    assert {q["key"][0] for q in data["items"] if q["reason"] == "native_alias_match"} == {"b", "4"}
    assert all(q["coverage"] == "conditional" for q in data["items"]
               if q.get("native_alias") and q["native_alias"] != "confirmed")
    assert cli.main(args + ["--native-aliases"]) == 0
    published = report.read_bytes()
    assert b"<!-- native-aliases v1 -->" in published and cli.main(args) != 0
    assert before == path.read_bytes()
    with closing(sqlite3.connect(path)) as db:
        db.execute("DELETE FROM ready_projection WHERE ref='b1'")
        db.commit()
    assert cli.main(args + ["--native-aliases"]) != 0 and report.read_bytes() == published


@pytest.mark.parametrize("issue", ["identity", "history", "manual", "state", "gaps", "source", "orphan"])
def test_native_alias_veto_precedes_any_layout(monkeypatch, issue):
    from contextlib import closing
    from core.workspace import saved_coverage_audit as audit

    row = dict(page_state="READY", events=1, employee_id="x", review_history_present=False,
               history_scope="unknown", review_status="not_reviewed")
    second = dict(row, **{"identity": dict(employee_id="y"), "history": dict(review_history_present=True),
                          "manual": dict(manual_classification="prior"), "state": dict(page_state="EXCLUDED"),
                          "gaps": dict(geometry_gap_ids=["g"])}.get(issue, {}))
    refs = [(("lot", "one"), row), (("lot", "two"), second)]
    item = dict(expected={r for r, _ in refs}, events=1, references=[row, second])
    if issue == "orphan":
        refs.pop()
    monkeypatch.setattr(audit.io, "projection", lambda *_: {"key": refs})
    with closing(sqlite3.connect(":memory:")) as db:
        db.execute("CREATE TABLE sources(lot,ref,active)")
        if issue == "source":
            db.execute("INSERT INTO sources VALUES('lot','two',0)")
        if issue == "orphan":
            with pytest.raises(ValueError, match="inventory changed"):
                audit.native_alias_results(db, {"key": item}, set())
        else:
            _, counts = audit.native_alias_results(db, {"key": item}, set())
            assert counts["held"] == 1 and counts["checked"] == 0


@pytest.mark.parametrize("kind", ["events_table", "non_attendance", "unknown"])
@pytest.mark.parametrize("case", ["match", "empty", "no_day", "conflict", "parse_error", "ocr", "layout"])
def test_native_inventory_evidence_is_independent_of_label(kind, case):
    import zlib
    from contextlib import closing
    from core.pipeline.fingerprints import fingerprint
    from core.workspace.saved_coverage_audit import _population_case

    page = _native_fixture([(0, "GG"), (30, "Timbrature"), (80, "Giustificativi")],
                           [(0, "Lu01" if case != "no_day" else "Data"), (30, "E0715"), (48, "U1600")],
                           [(0, "Ma02")])
    layout = page["integration_context"]["spatial_context"]
    if case == "conflict":
        layout["words"][5]["text"] = "E0715"
    layout.update(page_no=1, width=100, height=60, lines=[
        dict(line_id=line, word_indices=[w["word_index"] for w in layout["words"] if w["line_id"] == line])
        for line in ("L0", "L1", "L2")])
    revision = fingerprint(layout)
    source = dict(page_no=1, page_ref="p1", source_digest="b"*64)
    page["page_record"].update(source, page_kind=kind, parse_error=case == "parse_error",
                               extraction_method="ocr" if case == "ocr" else "native")
    page["integration_context"]["page"] = source
    page["geometry"].update(width=100, height=60, layout_revision=revision)
    page["diagnostics"] = dict(signals={"native_text": True}, layout_revision="bad" if case == "layout" else revision)
    events = [_native_event(4, 1, "E", "07:15"), _native_event(5, 1, "U", "16:00")] if case == "match" else []
    for event in events:
        event.update(type="event", page_ref="p1")
        event["anchor"]["layout_revision"] = revision
    page.update(page_ref="p1", entities=events)
    item = dict(events=len(events), state="EXCLUDED", references=[dict(lot="A")], native_bound=True)
    row = dict(page=1, source_sha256="b"*64, page_state="EXCLUDED", events=len(events))
    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript("""CREATE TABLE detail_projection(lot,ref,payload);
                            CREATE TABLE ready_projection(lot,ref,entity_id,payload);""")
        db.execute("INSERT INTO detail_projection VALUES('A','p1',?)",
                   (zlib.compress(json.dumps(dict(page=page)).encode()),))
        db.executemany("INSERT INTO ready_projection VALUES('A','p1',?,?)",
                       [(e["id"], json.dumps(e["value"])) for e in events])
        db.execute("PRAGMA query_only=ON")
        result = _population_case(db, item, [(("A", "p1"), row)], require_native=bool(events))
    if case == "match":
        assert result["status"] == "text_match" and result["occurrences"] == 2
    elif case == "empty":
        assert result["status"] == "proposal"
        assert [(c["action"], c["after"]) for c in result["changes"]] == [
            ("add", ("2024-01-01", "E", "07:15")), ("add", ("2024-01-01", "U", "16:00"))]
    else:
        assert result["status"] == "hold"


@pytest.mark.parametrize("edge", [
    [(0, "03"), (20, "E"), (22, "07"), (25, ":"), (27, "15")],
    [(20, "*U1410")], [(20, "U"), (23, "13:15")], [(20, "07"), (23, ":"), (25, "15")],
])
def test_native_text_holds_unbound_edge_punches(edge):
    from core.workspace.saved_coverage import native_proposals

    header = [(0, "GG"), (20, "Timbrature"), (70, "Giustificativi")]
    rows = [header, [(0, "Lu01"), (20, "E0715")], [(0, "Ma02")]]
    for data, index in [(rows + [edge], 4), ([edge] + rows, 4 + len(edge))]:
        if data[0] == edge and edge[0][1] == "07":
            continue
        score = native_proposals(_native_fixture(*data), [_native_event(index, 1, "E", "07:15")])
        assert score["status"] == "hold" and not score["changes"]


@pytest.mark.parametrize("reason", ["bound_rows", "bound_A2", "bound_A2_E2"])
def test_native_bound_requires_unchanged_unique_conditional_reference(reason):
    from core.workspace.saved_coverage_current import _native_candidates

    ref = dict(lot="A", events=2, state="READY", review_status="not_reviewed",
               independent=False, coverage_reason="unknown")
    row = dict(lot="A", reason=reason, current_events="2")

    def selected(refs, archive=row, *, enabled=True, approved=(), compared=()):
        return dict(_native_candidates({"k": refs}, {"k": archive}, {"k": 2}, approved,
                                       compared, native_bound=enabled))

    assert selected([ref])["k"]["archived"]
    assert not selected([ref], enabled=False)
    assert not selected([ref, ref])
    assert not selected([ref], compared={"k"})
    assert not selected([ref], approved={"k"})
    for state in ("REVIEW_REQUIRED", "EXCLUDED", "CLOSED_WITH_LIMITATIONS"):
        assert selected([dict(ref, state=state)])["k"]["state"] == state
    for edit in (dict(state="BLOCKED"), dict(review_status="partial"), dict(review_status="ok"),
                 dict(independent=True), dict(coverage_reason="printed_repetition_shortfall"), dict(events=0)):
        assert not selected([dict(ref, **edit)])
    for edit in (dict(lot="B"), dict(current_events="3"), dict(reason="bound_unknown"),
                 dict(reason="open_zones"), dict(reason="unresolved_inventory")):
        assert not selected([ref], dict(row, **edit))


def test_native_bound_cli_opt_in_and_summary_scope(snapshot, capsys, monkeypatch):
    from core.workspace import saved_coverage_audit as audit

    args, report = snapshot
    with pytest.raises(SystemExit):
        cli.main(args + ["--native-bound"])
    monkeypatch.setattr(audit, "confirmed_native_text", lambda db, candidates: (set(), {}))
    flags = ["--native-text", "--native-bound"]
    capsys.readouterr()
    assert cli.main(args + flags) == 0
    assert "Including archive matches=0/0" in capsys.readouterr().out
    before = report.read_bytes()
    assert b"native-bound v1" in before
    assert cli.main(args + ["--native-text"]) != 0
    assert report.read_bytes() == before
    capsys.readouterr()
    assert cli.main(args[:-1] + flags + ["--json", "--verbose"]) == 0
    assert json.loads(capsys.readouterr().out)["native_text"]["bound"] == dict(confirmed=0, checked=0)
    with pytest.raises(SystemExit):
        cli.main(args + ["--native-text", "--native-month"])
    assert cli.main(args + flags + ["--native-month"]) == 0
    before = report.read_bytes()
    assert b"native-month v1" in before
    assert cli.main(args + flags) != 0
    assert report.read_bytes() == before


@pytest.mark.parametrize("reason", ["unresolved_inventory", "open_zones"])
def test_native_month_candidate_is_explicit_and_uncontested(reason):
    from core.workspace.saved_coverage_current import _native_candidates

    ref = dict(lot="A", events=2, state="READY", review_status="not_reviewed", geometry_gaps=0,
               residual_gaps={}, independent=False, coverage_reason="unknown")
    row = dict(lot="A", reason=reason, current_events="2")

    def selected(reference=ref, archive=row, *, enabled=True, prior=None):
        return dict(_native_candidates({"k": [reference]}, {"k": archive}, prior or {}, (), (),
                                       native_bound=True, native_month=enabled))

    assert selected()["k"]["whole_month"]
    assert not selected(enabled=False)
    assert not selected(prior={"k": 3})
    for edit in (dict(geometry_gaps=1), dict(residual_gaps={"gap": 1}), dict(review_status="partial"),
                 dict(coverage_reason="printed_repetition_shortfall"), dict(archived_review="ai_archive_scope_unproven")):
        assert not selected(dict(ref, **edit))
    for edit in (dict(lot="B"), dict(current_events="1"), dict(reason="calendar_repeat")):
        assert not selected(archive=dict(row, **edit))


@pytest.mark.parametrize("issue", ["none", "orphan", "explicit", "moved", "unknown", "masked", "partial",
                                  "invalid_frame", "after_summary", "repeated", "missing_anchor", "header_punch"])
def test_native_whole_month_requires_an_intact_grid_and_proven_footer(issue):
    from core.workspace.saved_coverage import native_proposals

    rows = [[(0, "GG"), (30, "Ent"), (60, "Usc")]]
    for day in range(1, 32):
        if day == 31 and issue == "partial":
            continue
        weekday = ("Lu", "Ma", "Me", "Gi", "Ve", "Sa", "Do")[(day - 1) % 7]
        rows.append([(0, f"{weekday}{day:02d}")])
    rows[1].append((30, "07:15"))
    if issue == "repeated":
        rows.insert(3, rows[2])
    rows.append([(0, "Riepilogo")])
    if issue != "orphan":
        rows.append([(0, "Ferie"), (10, "Residuo"), (22, "Riepilogo")])
    rows.append([(0, "Saldo"), (10, "Ore"), (60, "U14:15" if issue == "explicit" else "14:15")])
    if issue == "after_summary":
        rows.append([(30, "07:00")])
    page = _native_fixture(*rows)
    layout = page["integration_context"]["spatial_context"]
    words = layout["words"]
    if issue == "header_punch":
        words[0]["text"] = "E1030"
    layout.update(width=100, height=500, page_no=1, lines=[
        dict(line_id=f"L{i}", word_indices=[w["word_index"] for w in words if w["line_id"] == f"L{i}"])
        for i in range(len(rows))])
    if issue == "moved":
        words[4].update(y0=50, y1=57)
    if issue == "invalid_frame":
        words[4].update(x0=-1)
    if issue == "unknown":
        page["page_record"]["year_month_source"] = "filename"
    events = [] if issue == "masked" else [_native_event(4, 1, "E", "07:15")]
    if issue == "missing_anchor":
        events[0].pop("anchor")
    result = native_proposals(page, events, verify_bound=True, whole_month=True)
    assert (result["status"] == "text_match") is (issue == "none")


def test_centered_punch_label_stays_clear_of_the_day_and_accounting_columns():
    from core.workspace.saved_coverage import native_proposals

    for x, expected in [(10, True), (2, False), (73, False)]:
        page = _native_fixture([(0, "Giorno"), (30, "Timbrature"), (80, "Mensa")],
                               [(0, "Lu01"), (20, "E0715")], [(0, "Ma02"), (x, "Ferie (351)")])
        event = _native_event(4, 1, "E", "07:15")
        status = native_proposals(page, [event], verify_bound=True)["status"]
        assert (status == "text_match") is expected


@pytest.mark.parametrize("label,accepted", [
    ("Permesso (351)", True), ("Ferie (99881)", True), ("Permesso (0715)", False),
    ("E 0715 (123)", False), ("Malattia E (300)", False), ("(123)", False),
    ("Riposo 14:15 (123)", False), ("Assenza (123) U1430", False), ("Ore 07 15 (120)", False),
])
def test_native_bound_coded_label_requires_complete_phrase_and_preserves_clocks(label, accepted):
    from core.workspace.saved_coverage import native_proposals

    page = _native_fixture([(0, "GG"), (20, "Timbrature"), (80, "Mensa")],
                           [(0, "Lu01"), (20, "E0715")], [(0, "Ma02"), (20, label)])
    event = _native_event(4, 1, "E", "07:15")
    assert native_proposals(page, [event])["status"] == "hold"
    result = native_proposals(page, [event], verify_bound=True)
    assert (result["status"] == "text_match") is accepted
    assert native_proposals(page, [], verify_bound=True)["status"] != "text_match"
    event["anchor"]["word_indices"].append(6)
    assert native_proposals(page, [event], verify_bound=True)["status"] == "hold"


@pytest.mark.parametrize("words", [[5], [4, 5, 6, 7], [4, 5, 6, 999], [4, 6], [4, 5, 6]])
def test_native_bound_matches_whole_clock_only(words):
    from core.workspace.saved_coverage import native_proposals

    page = _native_fixture([(0, "GG"), (30, "Ent"), (60, "Usc")],
                           [(0, "Lu01"), (30, "07"), (33, ":"), (35, "15")], [(0, "Ma02")])
    event = _native_event(4, 1, "E", "07:15")
    event["anchor"]["word_indices"] = words
    result = native_proposals(page, [event], verify_bound=True)
    assert (result["status"] == "text_match") is (words == [4, 5, 6])


def test_native_bound_holds_undated_clock_even_after_footer_separator():
    from core.workspace.saved_coverage import native_proposals

    page = _native_fixture([(0, "GG"), (30, "Ent"), (60, "Usc")],
                           [(0, "Lu01"), (30, "07:15")], [(0, "Ma02")],
                           [(0, "03")], [(60, "14:15")])
    result = native_proposals(page, [_native_event(4, 1, "E", "07:15")], verify_bound=True)
    assert result["reason"] == "unbound_column_clock"


def test_native_summary_label_does_not_create_a_detached_entry():
    from core.workspace.saved_coverage import native_proposals

    grid = [[(0, "GG"), (20, "Timbrature"), (70, "Giustificativi")],
            [(0, "Lu01"), (20, "E0715")], [(0, "Ma02")], [(0, "Riepilogo")]]
    footer = [(0, "Totale"), (10, "o"), (12, "r"), (14, "e"), (35, "07.15")]
    events = [_native_event(4, 1, "E", "07:15")]
    assert native_proposals(_native_fixture(*grid, footer), events)["status"] == "text_match"
    split = [(0, "R"), (1, "ID"), (3, "O"), (4, "T"), (5, "T"), (6, "E"), (20, "0")]
    assert native_proposals(_native_fixture(*grid, split), events)["status"] == "text_match"
    assert native_proposals(_native_fixture(*grid[:-1], split), events)["status"] == "hold"
    footer[3] = 28, "e"
    assert native_proposals(_native_fixture(*grid, footer), events)["status"] == "hold"


def test_native_continuation_dates_from_words_only():
    from core.workspace.saved_coverage_audit import _score_native

    page = _native_fixture([(0, "GG"), (20, "Timbrature"), (90, "Mensa")],
                           [(0, "Lu"), (5, "01"), (20, "e0715*"), (50, "U13:10"), (95, "12:30")],
                           [(20, "E13:45[0001]"), (50, "U20:32")], [(0, "Ma"), (5, "02")])
    events = [_native_event(5, 1, "E", "07:15"), _native_event(6, 1, "U", "13:10"),
              _native_event(8, 13, "E", "13:45"), _native_event(9, 13, "U", "20:32")]
    truth = [dict(date="2024-01-01", direction=e["value"]["event_kind"], time=e["value"]["event_time_hhmm"])
             for e in events]
    score = _score_native(page, events, truth)
    assert not score["before_exact"] and score["after_exact"]
    assert [c["target"] for c in score["changes"]] == ["id8", "id9"]
    assert all(c["action"] == "date" and c["after"][0] == "2024-01-01" for c in score["changes"])
    assert _score_native(page, events, [])["changes"] == score["changes"]
    assert events[2]["value"]["event_ts"].startswith("2024-01-13")
    for e in events[2:]:
        e["value"]["event_ts"] = e["value"]["event_ts"].replace("01-13", "01-01")
    assert _score_native(page, events, truth)["status"] == "text_match"


@pytest.mark.parametrize("heading", ["Giustif.", "GIUSTIF", "Giustificativi"])
def test_native_wrapped_punch_before_justifications(heading):
    from core.workspace.saved_coverage_audit import _score_native

    page = _native_fixture(
        [(0, "GG"), (20, "Timbrature"), (70, heading), (95, "Lavorate")],
        [(0, "01"), (5, "Lu"), (20, "E0715"), (42, "U1410")],
        [(20, "E18:32[0021]-09")],
        [(0, "02"), (5, "Ma"), (20, "U0731"), (70, "GG-ABC01"), (96, "07:31")])
    events = [_native_event(6, 1, "E", "07:15"), _native_event(7, 1, "U", "14:10"),
              _native_event(8, 18, "E", "18:32"), _native_event(11, 2, "U", "07:31")]
    truth = [dict(date=f"2024-01-{day:02}", direction=e["value"]["event_kind"],
                  time=e["value"]["event_time_hhmm"]) for day, e in zip((1, 1, 1, 2), events)]
    score = _score_native(page, events, truth)
    assert not score["before_exact"] and score["after_exact"]
    assert score["changes"] == [dict(action="date", target="id8", words=(8,),
                                    before=("2024-01-18", "E", "18:32"), after=("2024-01-01", "E", "18:32"))]
    assert score["before_events"] == score["after_events"] == 4
    assert _score_native(page, events, [])["changes"] == score["changes"]


@pytest.mark.parametrize("issue", ["no_header", "no_day_heading", "no_preceding_punch",
                                   "misaligned", "overlap", "near_following", "outside", "duplicate"])
def test_native_continuation_holds_when_not_bound(issue):
    from core.workspace.saved_coverage import native_proposals

    header = [(0, "GG" if issue != "no_day_heading" else "Other"), (20, "Timbrature"), (70, "Giustif.")]
    first = [(0, "Lu"), (5, "01")]
    if issue != "no_preceding_punch":
        first.append((20, "E0715"))
    continuation = [(24 if issue == "misaligned" else 20, "E0715" if issue == "duplicate" else "U1410")]
    if issue == "outside":
        continuation.append((76, "E1715"))
    page = _native_fixture([] if issue == "no_header" else header, first, continuation, [(0, "Ma"), (5, "02")])
    if issue in {"overlap", "near_following"}:
        word = page["integration_context"]["spatial_context"]["words"][-3]
        shift = -4 if issue == "overlap" else 2
        word["y0"] += shift
        word["y1"] += shift
    score = native_proposals(page, [])
    assert score["status"] == "hold" and not score["changes"]


@pytest.mark.parametrize("parts,clocks", [
    ([(20, "e0715I"), (35, "u1410*")], [("E", "07:15"), ("U", "14:10")]),
    ([(20, "E"), (22, "07"), (25, ":"), (27, "15")], [("E", "07:15")]),
    ([(20, "U1410E1410")], [("U", "14:10"), ("E", "14:10")]),
])
def test_native_unlabelled_rows_keep_printed_directions(parts, clocks):
    from core.workspace.saved_coverage import native_proposals

    page = _native_fixture([(0, "lu*01"), *parts], [(0, "ma"), (6, "02")])
    result = native_proposals(page, [])
    assert result["method"] == "dated_lines"
    assert [c["after"][1:] for c in result["changes"] if c["action"] == "add"] == clocks


@pytest.mark.parametrize("raw,expected", [
    ("07:20", "proposal"), ("U07:20", "hold"), ("24:00", "proposal"), ("00:00", "proposal"),
    ("U24:00", "hold"), ("24:01", "hold"), ("25:15", "hold"),
])
def test_native_column_direction_requires_containment(raw, expected):
    from core.workspace.saved_coverage import native_proposals

    def read(x):
        return native_proposals(_native_fixture(
            [(0, "Giorno"), (30, "Ent"), (60, "Usc"), (85, "Causale")],
            [(0, "01"), (5, "Lun"), (x, raw), (90, "17:25")], [(0, "02"), (5, "Mar")]), [])
    result = read(30)
    assert result["status"] == expected
    if expected == "proposal":
        change, = result["changes"]
        assert change["after"] == ("2024-01-01", "E", raw)
        assert bool(change.get("documentary_only")) == (raw in {"00:00", "24:00"})
    assert read(45)["status"] == "hold"


@pytest.mark.parametrize("case", ["missing_sign", "blank", "gap", "duplicate", "layout", "ocr",
                                  "wrong_weekday", "other_clock", "wrong_month", "no_anchor", "orphan"])
def test_native_holds_uncertain_rows(case):
    from core.workspace.saved_coverage import native_proposals

    row = [(0, "Lu"), (5, "01")]
    if case != "blank":
        row.append((20, "07:15" if case == "missing_sign" else "E07:15"))
    if case == "duplicate":
        row.append((42, "e0715"))
    next_row = [(0, "Me"), (5, "03")] if case == "gap" else [(0, "Ma"), (5, "02")]
    if case == "wrong_weekday":
        next_row[0] = (0, "Ve")
    if case == "wrong_month":
        next_row[1] = (5, "02/02")
    page = _native_fixture(row, next_row, [(20, "U14:15")] if case == "orphan" else [(0, "Fine")])
    events = []
    if case in {"layout", "no_anchor", "other_clock"}:
        events.append(_native_event(2, 1, "E", "07:16" if case == "other_clock" else "07:15"))
    if case == "layout":
        page["geometry"]["layout_revision"] = "changed"
    if case == "no_anchor":
        events[0]["anchor"]["word_indices"] = []
    if case == "ocr":
        page["integration_context"]["spatial_context"]["words"][0]["confidence"] = 1.0
    assert native_proposals(page, events)["status"] == "hold"


def test_native_simulation_modes_and_partial(current_workspace, tmp_path, caplog, capsys, monkeypatch):
    from core.pipeline import progress
    from core.workspace import saved_coverage_io as io

    def scope(path, seed, expected):
        assert seed == "trial" and expected == 2
        return [dict(id=f"B{i}", copertura_prima="undetermined", revisione_iniziale="1") for i in [1, 2]]

    page = _native_fixture([(0, "Lu"), (5, "01"), (20, "E0715")], [(0, "Ma"), (5, "02")])
    event = _native_event(2, 1, "E", "07:15")
    truth = [dict(date="2024-01-01", direction="E", time="07:15")]
    monkeypatch.setattr(io, "native_scope", scope)
    monkeypatch.setattr(io, "native_case", lambda db, item: (page, [event], truth))
    args = ["--runs", str(tmp_path), "--simulate-native", "trial", "2"]
    for options in ([], ["--verbose"], ["--json"]):
        assert cli.main(args + options) == 0
        out = capsys.readouterr().out
        if options == ["--json"]:
            assert json.loads(out)["summary"]["matched"] == 2
        else:
            assert "matched=2" in out and "B1" not in out
    with pytest.raises(SystemExit):
        cli.main(args + ["--update-summary"])
    with pytest.raises(SystemExit):
        cli.main(args + ["--current"])
    with pytest.raises(SystemExit):
        cli.main(args + ["--output", str(tmp_path)])
    monitor = progress.progress_operation
    monkeypatch.setattr(progress, "progress_operation", lambda *a, **k: monitor(*a, **k, interval=0.02))

    def stall(db, item):
        assert db.execute("PRAGMA query_only").fetchone()[0] == 1
        if item["id"] == "B1":
            time.sleep(0.10)
            raise ValueError("invalid binding")
        return page, [event], []

    monkeypatch.setattr(io, "native_case", stall)
    with caplog.at_level(logging.INFO):
        assert cli.main(args) == 2
    assert "heartbeat" in caplog.text and "stato=partial" in caplog.text
    assert "invalid=1 errors=1" in capsys.readouterr().out


@pytest.mark.parametrize("change", ["none", "wrong_count", "same_pdf", "other_seed", "partial"])
def test_native_sample_is_explicit_and_disjoint(change, monkeypatch):
    from core.workspace import saved_coverage_io as io

    rows = [dict(id=f"B0{i}", prova=str(i), rif_sha=str(i), chiave=f"pdf{i}-1", tipo="nativo",
                 copertura_prima="conditional", revisione_iniziale="42", lettura="integrale",
                 stato="READY", seme="dev") for i in [1, 2]]
    monkeypatch.setattr(io, "records", lambda path: [*rows, dict(rows[0], seme="next")])
    if change == "none":
        assert io.native_scope(None, "dev", 2) == rows
        return
    if change == "same_pdf":
        rows[1]["chiave"] = "pdf1-2"
    if change == "partial":
        rows[0]["lettura"] = "parziale"
    with pytest.raises(ValueError):
        io.native_scope(None, "missing" if change == "other_seed" else "dev", 1 if change == "wrong_count" else 2)


@pytest.mark.parametrize("direction", ["E", "U"])
@pytest.mark.parametrize("omitted", [0, 1, None])
def test_native_midnight_preserves_printed_identity_and_minute(direction, omitted):
    from core.workspace.saved_coverage_audit import _score_native

    page = _native_fixture([(0, "lu01"), (20, "U2400")],
                           [(0, "ma02"), (20, direction + "00:00")])
    events = [_native_event(1, 2, "U", "00:00"), _native_event(3, 2, direction, "00:00")]
    events[0]["value"]["event_time_hhmm"] = "24:00"
    truth = [dict(date="2024-01-01", direction="U", time="24:00"),
             dict(date="2024-01-02", direction=direction, time="00:00")]
    assert _score_native(page, events, truth)["status"] == "text_match"
    kept = [] if omitted is None else [events[1 - omitted]]
    result = _score_native(page, kept, truth)
    assert result["status"] == "proposal" and not result["before_exact"] and result["after_exact"]
    expected = [0, 1] if omitted is None else [omitted]
    assert result["changes"] == [
        dict(action="add", target=None, before=None, words=(1 + 2*i,),
             after=(truth[i]["date"], truth[i]["direction"], truth[i]["time"]),
             documentary_only=True, effective_minute="2024-01-02 00:00",
             same_minute_direction=direction == "U") for i in expected]


@pytest.mark.parametrize("month,first,last,following", [
    (2, "me28", "gi29", "2024-03-01"), (12, "lu30", "ma31", "2025-01-01"),
])
def test_native_midnight_bound_to_split_words_at_period_end(month, first, last, following):
    from core.workspace.saved_coverage import native_proposals

    page = _native_fixture([(0, first)], [(0, last), (20, "U"), (22, "24"), (25, ":"), (27, "00")])
    page["page_record"]["page_month"] = month
    page["integration_context"]["period"] = f"2024-{month:02}"
    change, = native_proposals(page, [])["changes"]
    assert change["words"] == (2, 3, 4, 5)
    assert change["after"] == (f"2024-{month:02}-{last[2:]}", "U", "24:00")
    assert change["effective_minute"] == following + " 00:00" and change["documentary_only"]


@pytest.mark.parametrize("issue", ["duplicate", "shared", "missing_layout", "direction", "date", "reused"])
def test_native_midnight_rejects_unproven_or_duplicate_additions(issue):
    from core.workspace.saved_coverage import native_proposals

    raw = {"shared": "E0000U2400", "direction": "00:00"}.get(issue, "E0000")
    head = [(0, "lu01"), (20, raw)]
    if issue == "duplicate":
        head.append((40, "E00:00"))
    page = _native_fixture(head, [(0, "ma02")])
    if issue == "missing_layout":
        page["geometry"]["layout_revision"] = ""
    events = [_native_event(1, 2, "E", "00:00")] if issue == "date" else []
    if issue == "reused":
        events = [_native_event(8, 1, "E", "00:00")]
    result = native_proposals(page, events)
    assert result["status"] == "hold" and result["changes"] == []


def test_native_baseline_requires_the_signed_values_and_source_page(monkeypatch):
    from contextlib import closing
    from hashlib import sha256
    from core.integration import workspace_review_receive as receive
    from core.workspace import saved_coverage_io as io

    event = dict(_native_event(2, 1, "E", "07:15"), page_ref="R", provenance=dict(origin="parser"))
    signature = receive.events_signature([event["value"]])
    item = dict(id="B01", prova="source", seme="dev", revisione_iniziale="1",
                revisione_lettura="3", rif_sha=sha256(b"L|R").hexdigest(), chiave="pdf-2",
                eventi_prima="1", firma_prima=signature)
    reading = dict(metadata=dict(pilot_id="B01", assignment="dev-B01", prior_revision=2, page_no=2,
                                 before_events_sha256=signature), source_digest="pdf", revision="abc",
                   observations=[])
    page = dict(page_ref="R", page_record=dict(source_digest="pdf"), integration_context=dict(
        revision="abc", page=dict(source_digest="pdf", page_no="2"), spatial_context=dict(page_no=2)))
    monkeypatch.setattr(receive, "checked_reading", lambda *args: reading)
    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript("""
            CREATE TABLE sources(lot,ref,id,kind);
            CREATE TABLE pages(lot,ref,payload);
            CREATE TABLE parsed_entities(lot,ref,kind,payload);
            INSERT INTO sources VALUES('L','R','source','ai');
        """)
        db.execute("INSERT INTO pages VALUES('L','R',?)", (json.dumps(page),))
        db.execute("INSERT INTO parsed_entities VALUES('L','R','event',?)", (json.dumps(event),))
        assert io.native_case(db, item) == (page, [event], [])
        with pytest.raises(ValueError):
            io.native_case(db, dict(item, chiave="pdf-1"))
        with pytest.raises(ValueError):
            io.native_case(db, dict(item, firma_prima="different"))
        event["value"]["event_kind"] = "U"
        db.execute("UPDATE parsed_entities SET payload=?", (json.dumps(event),))
        with pytest.raises(ValueError):
            io.native_case(db, item)


def test_omission_masks_are_distinct_and_day_aware():
    from core.workspace.saved_coverage_audit import _masked_sets

    stamps = [("2024-01-01", "E", "08:00"), ("2024-01-01", "U", "14:00"),
              ("2024-01-02", "E", "09:00"), ("2024-01-04", "U", "06:00")]
    trials = list(_masked_sets(stamps))
    assert len(trials) == len({frozenset(mask) for _, mask in trials})
    assert ("day", {0, 1}) in trials and ("two_days", {0, 1, 2}) in trials
    assert ("direction", {1, 3}) in trials and ("page", {0, 1, 2, 3}) in trials
    assert ("two_days", {2, 3}) not in trials
    assert sum(kind == "single" for kind, _ in trials) == 4


def test_recovery_modes_and_partial_sources(current_workspace, tmp_path, monkeypatch, capsys, caplog):
    from core.workspace import saved_coverage_io as io
    from core.workspace import coverage_positive_rule_probe as probe

    args = ["--runs", str(tmp_path), "--simulate-recovery", "development", "1", "3"]
    scope = [dict(id="B0"+str(i), tipo="nativo" if i == 1 else "OCR",
                  lettura="parziale" if i == 4 else "integrale", copertura_prima="undetermined",
                  revisione_iniziale="1") for i in range(1, 5)]

    def select(path, seed, expected, *, ocr):
        assert seed == "development" and (expected, ocr) == (1, 3)
        return scope

    def case(db, row):
        assert db.execute("PRAGMA query_only").fetchone()[0] == 1
        assert row["id"] != "B04"
        page = _native_fixture([(0, "lu01"), (20, "E0715"), (36, "U1410")], [(0, "ma02")])
        events = [_native_event(1, 1, "E", "07:15"), _native_event(2, 1, "U", "14:10")]
        observed = [dict(date="2024-01-01", direction=s, time=t) for s, t in [("E", "07:15"), ("U", "14:10")]]
        if row["id"] == "B02":
            events.pop()
        return page, events, observed

    def ocr(page, events):
        return dict(status="hold", changes=[], review=[dict(action="inspect", direction=None, time="14:10")])

    monkeypatch.setattr(io, "native_scope", select)
    monkeypatch.setattr(io, "native_case", case)
    monkeypatch.setattr(probe, "ocr_proposals", ocr)
    for mode in [[], ["--verbose"], ["--json"]]:
        with caplog.at_level(logging.INFO):
            assert cli.main(args + mode) == 0
        out = capsys.readouterr().out
        if mode == ["--json"]:
            obj = json.loads(out)
            assert obj["summary"]["ocr_partial"] == 1
            assert obj["summary"]["ocr_unresolved"] == 1
            assert obj["items"][3]["status"] == "partial_reading"
            assert obj["omissions"]["page"] == {"exact": 1}
            assert obj["ocr_omissions"]["page"] == {"held": 1}
            assert "omissions" not in obj["items"][1]
        else:
            assert "multiple=1/1" in out and "ocr_additions=0" in out and "B01" not in out
    assert "Native recovery" in caplog.text and "Saved OCR recovery" in caplog.text
    for invalid in [["--current"], ["--simulate-native", "another", "1"], ["--update-summary"],
                    ["--output", str(tmp_path)]]:
        with pytest.raises(SystemExit):
            cli.main(args + invalid)
    monkeypatch.setattr(probe, "ocr_proposals", lambda *a: dict(
        status="proposal", changes=[dict(action="add", before=None, after=("2024-01-01", "E", "19:00"))]))
    assert cli.main(args + ["--json"]) == 2
    assert json.loads(capsys.readouterr().out)["summary"]["errors"] > 0


def test_ocr_prior_rejects_active_review_and_protected_history():
    from contextlib import closing
    from core.pipeline.fingerprints import fingerprint
    from core.workspace.saved_coverage_io import _ocr_baseline

    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript("""
            CREATE TABLE sources(lot,ref,id,kind,origin,payload,active);
            CREATE TABLE parsed_entities(lot,ref,ordinal,payload);
            CREATE TABLE parsed_gaps(lot,ref,ordinal,payload);
        """)
        source = dict(review_source_id="test", operation="ENTITY_REVISION")
        sid = fingerprint(["lot", "page", "history", source])
        db.execute("INSERT INTO sources VALUES('lot','page',?,'history','ai',?,1)", (sid, json.dumps(source)))
        assert _ocr_baseline(db, {}, "lot", "page", "test") == []
        for rid in (sid, "other"):
            with pytest.raises(ValueError):
                _ocr_baseline(db, {}, "lot", "page", rid)
        db.execute("UPDATE sources SET origin='manual'")
        with pytest.raises(ValueError):
            _ocr_baseline(db, {}, "lot", "page", "test")


def _supplement_page(shifts):
    """Two artificial January calendars with independent explicit stamps and totals."""
    def end(xs, text):
        return [(x - len(s), s, x) for x, s in zip(xs, text.split(), strict=True)]

    def begin(xs, text):
        return [(x, s, x + len(s)) for x, s in zip(xs, text.split(), strict=True)]

    days = [[(14, f"{i:02}", 23.6), (28, ("Lu", "Ma", "Me", "Gi", "Ve", "Sa", "Do")[(i-1) % 7], 38)]
            for i in range(1, 32)]
    if shifts:
        header = end([23.6, 93., 253., 281.8, 329.6, 441.2, 486.2, 507.4, 537.4, 569.8, 599.8,
                      658.2, 680.8, 709.6, 744., 768., 825.],
                     "GG Timbrature Timbr. Mensa Assenze Teoriche Lavorate D N DF NF Scostam. Ore escl. Turni Rep. Turni")
        header[1] = (45, "Timbrature", 93)
        header[2] = (224.2, "Timbr.", 253)
        header[-1] = (801, "Turni", 825)
        days[0].append((46, "E20:00[0090]", 103.6))
        days[1].extend([(46, "U06:00[0090]", 103.6), (131, "E21:00[0075]", 188.6)])
        days[2].append((46, "U07:00[0075]", 103.6))
        for day, code in zip(days, ["3E", "3U,3E", "3U"] + ["0"] * 28, strict=True):
            day.extend([(408, "00:00", 432), (827 - 4.8 * len(code), code, 827)])
        lines = [header, *days]
    else:
        header = end([18.9, 72.8, 303.6, 461.6, 490.4, 552., 580.8],
                     "GG Timbrature Giustificativi Deb.gg LAV. Scost(+)Scost.ne BP")
        header[2] = (263.2, "Giustificativi", 303.6)
        for day in days:
            day[0:2] = [(8.8, day[1][1] + day[0][1], 29.4)]
        days[0].extend([(36, "E0700", 56.2), (67.1, "-12", 77.7), (79.5, "U1500", 100.9),
                        (111.8, "-12", 122.4), *end([461.6, 490.4, 525.6], "07.00 08.00 01.00")])
        lines = [header, *days, end([490.4, 525.6], "08.00 01.00"),
                 end([25, 88, 122.4, 145, 161, 199.2, 218, 253, 281.6, 303, 330, 358.4,
                      383, 399, 420, 440, 468.8, 490, 530, 577.6],
                     "Dovuto contrattuale 07.00 Ore rese 08.00 Ore lavorate 08.00 Saldo mese 01.00 "
                     "Saldo al mese prec. 00.10 Saldo complessivo 01.10"),
                 end([30, 55, 76.8, 100, 145, 175, 207, 252.8, 270, 307, 345, 368.],
                     "Buoni pasto 0 Str liquidato nel mese 00.00 Str liquidato nell'anno 00.00"),
                 end([23, 45, 70, 100, 140.8, 150, 152, 153, 154, 155, 156, 180.8,
                      220, 254.4, 274, 340, 378, 430, 577.6],
                     "Ind. festive: ore (num.) 0 r id o t t e 0 Ind.nott.ore 00.00 Tur.rep. "
                     "H.mag.10% Ind. presenza INDTU(0,00)=00,00"),
                 begin([12.8, 234.4, 256.94, 281.5, 304.39, 420., 486.4, 532.35],
                       "Presenze FerD FerN FesD FesN Totale Pres.liquidata totale"),
                 begin([12.8, 55.2, 100, 138, 170, 238., 260., 282., 303.9, 420., 486.4],
                       "016 PREST.AGG.riduzione liste di attesa 00.10 00.20 00.00 00.00 00.30 00.00"),
                 begin([12.8, 234.4, 246., 272.8, 322.4, 368.8, 390., 420., 441., 466.4, 512., 556.8],
                       "Assenze del mese Comp.prec. Comp.corr. Fruito prec. Fruito corr. Res.prec. Res.corr. Res.TOT.")]
        for label in ["A-01 (G) FERIE", "E-52*1 (G) 1*Mal.figlio 4-14aa dlgs 151/01 non retr",
                      "PB36 (H) Permesso breve da recuperare 36 ore anno", "VMH (H) VISITA MEDICA AD ORE"]:
            numbers = "00.00 " * 8 if "(H)" in label else "0 2 3 1 1 1 2 3"
            lines.append(begin([12.8, 36., *(55.2 + 20*j for j in range(len(label.split())-2))], label)
                         + begin([234.4, 272.8, 322.4, 368.8, 420., 466.4, 512., 556.8], numbers))
    page = _native_fixture(*[[(x, s) for x, s, _ in row] for row in lines])
    frame = page["integration_context"]["spatial_context"]
    frame.update(width=850, height=550, page_no=1, lines=[])
    events = []
    idx = 0
    for i, row in enumerate(lines):
        frame["lines"].append(dict(line_id=f"L{i}", word_indices=list(range(idx, idx + len(row)))))
        for _, token, right in row:
            frame["words"][idx].update(x1=right, y1=10*i + 8)
            if token[0] in "EU" and token[1:2].isdigit():
                events.append(_native_event(idx, i, token[0], token[1:6] if shifts else token[1:3] + ":" + token[3:]))
            idx += 1
    return page, events


@pytest.mark.parametrize("shifts", [True, False])
def test_native_supplements_preserve_required_evidence(shifts):
    from core.workspace.saved_coverage import native_proposals

    page, events = _supplement_page(shifts)
    before = json.dumps(page)
    for flags in ({}, dict(whole_month=True)):
        assert native_proposals(page, events, verify_bound=True, **flags)["status"] == "hold"
    for flags in (dict(whole_month=True), dict(alias_totals=True)):
        flags.update(verify_bound=True, printed_labels=True)
        proof = native_proposals(page, events, **flags)
        assert proof["status"] == "text_match" and not proof["changes"] and proof["occurrences"] == len(events)
        for altered in [events[:-1], events + events[:1]]:
            assert native_proposals(page, altered, **flags)["status"] != "text_match"
    assert json.dumps(page) == before


@pytest.mark.parametrize("shifts,token,value", [
    (True, "3U,3E", "3E,3U"), (True, "3U,3E", "3U,1"), (True, "3U,3E", "3U,3E*"),
    (True, "3E", "3U"), (True, "3U", "0"), (True, "U06:00[0090]", "E06:00[0090]"),
    (True, "3U,3E", "x"), (True, "3U", "y"), (True, "00:00", "x"),
    (True, "3U,3E", "extra"), (True, "Rep.", "Turni"), (True, "0", "E0830"),
    (False, "E-52*1", "E-52*2"), (False, "E-52*1", "E0730"), (False, "E-52*1", "extra"),
    (False, "E-52*1", "x"), (False, "E-52*1", "y"), (False, "01.10", "01.09"),
    (False, "07.00", "07.01"), (False, "-12", "x"), (False, "-12", "-715"),
    (False, "00.30", "00.31"), (False, "Res.TOT.", "x"), (False, "3", "08:00"),
    (False, "PB36", "extra"), (False, "0", "715"), (False, "00.10", "x"),
])
def test_native_supplements_veto_incomplete_or_displaced_cells(shifts, token, value):
    from core.workspace.saved_coverage import native_proposals

    page, events = _supplement_page(shifts)
    frame = page["integration_context"]["spatial_context"]
    word = next(w for w in frame["words"] if w["text"] == token)
    if value in ("x", "y"):
        for suffix in ("0", "1"):
            word[value + suffix] += 2 if value == "x" else 10
    elif value == "extra":
        index = len(frame["words"])
        frame["words"].append(dict(word, text="07:15", x0=311, x1=327, word_index=index))
        frame["lines"][int(word["line_id"][1:])]["word_indices"].append(index)
    else:
        word["text"] = value
    proof = native_proposals(page, events, verify_bound=True, whole_month=True, printed_labels=True)
    assert proof["status"] != "text_match"


def _numbered_columns_page():
    def row(coords, text):
        return list(zip(coords, text.split(), strict=True))

    lines = [row([.11, 27.11, 54.11, 91.91, 129.71, 167.51, 205.31, 243.11, 270.11, 307.91,
                  345.71, 388.91, 437.51, 486.11, 502.31, 545.51, 588.71, 626.51],
                 "Data Turn Ent-1 Usc-1 Ent-2 Usc-2 Mens Calc Cont. Model Dovut Turno Debit PD Guardia AggObb "
                 "caus. Giustificativo")]
    for day in range(1, 32):
        weekday = ("Lu", "Ma", "Me", "Gi", "Ve", "Sa", "Do")[(day - 1) % 7]
        dated = [(.11, f"{day:02d}"), (16.31, weekday)]
        if day == 1:
            dated.extend(row([59.51, 91.91, 129.71, 167.51], "7,15 12,00 15,00 18,30"))
        lines.append([*dated, (199.91, "!")])
    lines.extend([[(.11, "Contatori")]] * 10)
    base = [.11, 21.71, 32.51, 54.11, 232.31]
    lines.extend([[(205.31, "----------")], row([.11, 37.91, 232.31], "Totale progressivo 4,25"),
                  row(base, "RIS e 118 timbrato 1,50"), row(base, "RIS e 118 liquidato 0,45-"),
                  [(205.31, "----------")], row([.11, 37.91, 232.31], "Totale progressivo 5,30")])
    page = _native_fixture(*lines)
    frame = page["integration_context"]["spatial_context"]
    frame.update(width=850, height=550, page_no=1, lines=[])
    start = 0
    for i, words in enumerate(lines):
        ids = list(range(start, start + len(words)))
        frame["lines"].append(dict(line_id=f"L{i}", word_indices=ids))
        for index in ids:
            w = frame["words"][index]
            w.update(x1=w["x0"] + 5.4 * len(w["text"]), y0=i * 6.36, y1=i * 6.36 + 6)
        start += len(words)
    stamps = [("E", "07:15"), ("U", "12:00"), ("E", "15:00"), ("U", "18:30")]
    return page, [_native_event(20 + i, 1, sign, clock) for i, (sign, clock) in enumerate(stamps)]


@pytest.mark.parametrize("token,change", [
    ("", ""), ("Usc-2", "Ent-2"), ("Ent-1", "Ent-2"), ("Usc-1", "x"), ("7,15", "x"),
    ("18,30", "18,31"), ("15,00", "150"), ("118", "119"), ("118", "x"), ("e", "E"),
    ("timbrato", "liquidato"), ("5,30", "5,31"), ("0,45-", "0,45"), ("!", "06:30"),
    ("Contatori", "715"), ("progressivo", "extra"), ("e", "extra"), ("12,00", "extra")
])
def test_explicit_numbered_slots_and_balanced_footer(token, change):
    from core.workspace.saved_coverage import native_proposals

    page, events = _numbered_columns_page()
    frame = page["integration_context"]["spatial_context"]
    if token:
        word = next(w for w in frame["words"] if w["text"] == token)
        if change == "x":
            word.update(x0=word["x0"] + 1, x1=word["x1"] + 1)
        elif change == "extra":
            index = len(frame["words"])
            frame["words"].append(dict(word, text="10:15", x0=410, x1=437, word_index=index))
            frame["lines"][int(word["line_id"][1:])]["word_indices"].append(index)
        else:
            word["text"] = change
    before = json.dumps(page)
    for flags in ({}, dict(whole_month=True)):
        assert native_proposals(page, events, verify_bound=True, **flags)["status"] == "hold"
    for mode in ("whole_month", "alias_totals"):
        flags = {mode: True, "verify_bound": True, "printed_labels": True}
        result = native_proposals(page, events, **flags)
        assert (result["status"] == "text_match") is (not token)
        if not token:
            assert result["occurrences"] == 4 and not result["changes"]
            for changed in [events[1:], events + events[:1]]:
                assert native_proposals(page, changed, **flags)["status"] != "text_match"
            events[0]["value"]["event_kind"] = "U"
            assert native_proposals(page, events, **flags)["status"] != "text_match"
            events[0]["value"]["event_kind"] = "E"
    assert json.dumps(page) == before
