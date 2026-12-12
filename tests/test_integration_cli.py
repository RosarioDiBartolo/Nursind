"""Exercise operator CLI semantics on legacy fixtures without verified geometry."""
import csv
import json
from pathlib import Path
import shutil
import subprocess
import sys

import pytest

from core.events.extraction.stream_outputs import EventOutputWriter
from core.integration.delivery import delivery_inputs
from core.integration.validation import FIELDS
from core.tools.consegna.service import build

CLI = Path(__file__).resolve().parents[1] / "src/scripts/review.py"
REF = "docs/card.json#p1"
DAY = "2020-11-12"


def command(root, action, *args, ok=True):
    result = subprocess.run([sys.executable, str(CLI), action, "--json", "--run",
                             str(root.parent.parent), "--lot", root.parent.name,
                             *(["--origin", "manual_integration"] if action in {"validate", "ingest"} else []),
                             *map(str, args), *([] if ok else ["--strict"])], capture_output=True, text=True)
    assert (result.returncode == 0) == ok, (result.stdout, result.stderr)
    return json.loads(result.stdout) if ok else result.stderr


def publish(root, state="PARTIAL", resolved=None, known_date=True):
    context = dict(source_doc_json="docs/card.json", source_file_id="card", source_file_name="card.pdf",
                   source_file_link="https://example.test/card.pdf", source_employee="Test",
                   source_drive_path="Test/card.pdf")
    def event(kind, time, word):
        return dict(**context, event_id=f"{REF}:{word}", event_kind=kind, event_time_hhmm=time,
                    event_ts=f"{DAY} {time}:00", event_raw=f"{kind} {time}", source_page_no=1,
                    source_line_id="line1", source_event_ref=f"{REF}:line=line1:w{word}", parser_id="explicit_punches")
    events = [event("E", "07:30", 2)] if known_date else []
    if resolved:
        events.append(event("U", resolved, 5))
    candidates = [dict(line_id="line1", word_index=5, time=resolved or "14:00", direction="U",
                       status="matched" if resolved else "unresolved", reason="incompatible_source_anchor")]
    evidence = dict(rows=[dict(line_id="line1", status="matched", text="12 GIO")],
                    row_dates=[dict(line_id="line1", day=12, date=DAY if known_date else None)],
                    punches=candidates, uncertain=[], validation={"issues": []})
    page = dict(**context, page_no=1, page_ref=REF, page_year=2020 if known_date else "",
                page_month=11 if known_date else "", decision="parsed", quality_state=state,
                quality_reasons="unmatched_punch_candidates", events_extracted=len(events), _evidence=evidence)
    directory = root / "events"
    directory.mkdir(exist_ok=True, parents=True)
    with EventOutputWriter(directory, "events.csv", "pages.csv") as writer:
        writer.append(events, [page])
    shutil.copyfile(directory / "events.csv", directory / "events.cleaned.csv")


def batch(tmp, rows):
    path = tmp / "integration.csv"
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, [*FIELDS, "depends_on"])
        writer.writeheader()
        writer.writerows(rows)
    return path


def proposal(page, kind, **overrides):
    key = next(k for k, v in page["targets"].items() if v["kind"] == kind)
    return dict(dict(page_ref=REF, revision=page["revision"], target=key, date=DAY,
                     time="14:00" if kind == "event" else "", direction="U" if kind == "event" else ""),
                **overrides)


def test_ingest_delivery_and_new_parser(tmp_path):
    root = tmp_path / "Lotto/artifacts"
    publish(root)
    result = command(root, "export")
    page, = result["pages"]
    assert page["protected_events"][0]["event_time_hhmm"] == "07:30"
    assert page["row_dates"]["line1"]["date"] == DAY
    row = proposal(page, "event")
    path = batch(tmp_path, [row])
    command(root, "validate", path)
    assert not (root / "integration/history.json").exists()
    for change in (dict(target="invented"), dict(direction="E"), dict(date="2020-11-13"),
                   dict(time="07:30"), dict(bbox="[0,0,-1,2]"), dict(revision="old")):
        command(root, "ingest", batch(tmp_path, [row, {**row, **change}]), ok=False)
        assert not (root / "integration/history.json").exists()
    batch(tmp_path, [row])
    command(root, "ingest", path)
    assert command(root, "ingest", path)["counts"] == {"DUPLICATE": 1}
    snap = command(root, "export")
    assert snap["coverage"]["parser_ratio"] == 0 and snap["coverage"]["effective_ratio"] == 1

    lot = root.parent
    (lot / "pipeline.json").write_text(json.dumps({"pipeline": {"base_output_dir": "artifacts"},
                                                  "drive": {"root_id": "root"}}))
    (tmp_path / "indice.json").write_text(json.dumps({"runs": [{"config": "Lotto/pipeline.json",
                                                               "criterio": "M P N"}]}))
    for file, payload in {
        "scan/included.index.json": {"root_id": "root", "files": {"card": {
            "employee": "Test", "employee_id": "employee", "file_name": "card.pdf", "drive_path": "Test/card.pdf"}}},
        "documents/included_documents.index.json": {"files": {"card": {"outputs": {}}}},
        "documents/excluded_documents.index.json": {"files": {}},
    }.items():
        p = root / file
        p.parent.mkdir(exist_ok=True)
        p.write_text(json.dumps(payload))
    target = tmp_path / "Consegna"
    build(tmp_path, target, 1)
    with (target / "Lotto/conteggi.csv").open(encoding="utf-8-sig") as stream:
        counts, = csv.DictReader(stream)
    assert counts["totale"] == "1"
    with (target / "Lotto/copertura_file.csv").open(encoding="utf-8-sig") as stream:
        file, = csv.DictReader(stream)
    assert (file["eventi_parser"], file["eventi_integrati"], file["eventi"]) == ("1", "1", "2")
    assert json.loads((target / "Lotto/integrazioni.json").read_bytes())[0]["coverage"] == snap["coverage"]
    for time, status in [("14:00", "redundant"), ("14:10", "conflicting")]:
        publish(root, "COMPLETE", time)
        new = command(root, "export")
        assert new["history"][0]["status"] == status and new["history"][0]["time"] == "14:00"
        assert not new["pages"]
        command(root, "ingest", path, ok=False)


def test_dates_and_stale_csv(tmp_path):
    root = tmp_path / "Lotto/artifacts"
    publish(root, known_date=False)
    page, = command(root, "export")["pages"]
    rows = [proposal(page, "period", date="2020-11"), proposal(page, "date")]
    path = batch(tmp_path, rows)
    command(root, "ingest", path)
    for change in [dict(date="2020-12-12"), dict(date="2020-11-13")]:
        command(root, "validate", batch(tmp_path, [proposal(page, "event", **change)]), ok=False)
    command(root, "ingest", batch(tmp_path, [proposal(page, "event", bbox="[1,2,3,4]")]))
    publish(root)
    new = command(root, "export")
    # This legacy fixture has no PDF digest or frozen spatial anchor. Parser
    # dates can become redundant, but the old punch cannot be safely replayed.
    assert [r["status"] for r in new["history"]] == ["redundant", "redundant", "conflicting"]
    assert new["history"][2]["semantic_status"] == "active"
    assert new["history"][2]["spatial_status"] == "SOURCE_UNVERIFIED"
    command(root, "validate", path, ok=False)


@pytest.mark.parametrize("state", ["COMPLETE", "NON_ATTENDANCE", "EMPTY_VALID", "EXTRACTION_ERROR", "PARSER_ERROR"])
def test_protected_pages(tmp_path, state):
    root = tmp_path / "Lotto/artifacts"
    publish(root, state)
    assert command(root, "export")["pages"] == []
    result = command(root, "ingest", batch(tmp_path, [dict(page_ref=REF, revision="x", target="x")]))
    assert result["counts"] == {"PAGE_NOT_ALLOWED": 1}
    assert result["persisted"] == 0
    assert not (root / "integration/history.json").exists()


@pytest.mark.parametrize("state", ["UNRECOGNIZED", "UNSUPPORTED"])
def test_unrecognized_pages_excluded(tmp_path, state):
    root = tmp_path / "Lotto/artifacts"
    publish(root, state, known_date=False)
    assert command(root, "export")["pages"] == []
    result = command(root, "ingest", batch(tmp_path, [
        dict(page_ref=REF, revision="x", target="x", date=DAY)
    ]))
    assert result["counts"] == {"PAGE_NOT_ALLOWED": 1}
    assert not (root / "integration/history.json").exists()


def test_ambiguous_protected_anchor_and_stale_partial(tmp_path):
    root = tmp_path / "Lotto/artifacts"
    publish(root, "AMBIGUOUS")
    evidence_path = root / "events/page_evidence.jsonl"
    evidence = json.loads(evidence_path.read_bytes())
    evidence["punches"].append(dict(line_id="line1", word_index=2, time="09:10", status="conflict"))
    evidence_path.write_text(json.dumps(evidence))
    page, = command(root, "export")["pages"]
    assert len(page["open_targets"]) == 1
    row = proposal(page, "event")
    evidence["punches"][0]["reason"] = "ambiguous_direction"
    evidence_path.write_text(json.dumps(evidence))
    path = batch(tmp_path, [row])
    result = command(root, "validate", path)
    assert result["counts"] == {"STALE": 1}
    command(root, "ingest", path, ok=False)
    report = json.loads((path.with_suffix(".report") / "report.json").read_bytes())
    assert report["counts"] == {"STALE": 1}
    assert report["blocked"] is True
    assert report["persisted"] == 0
    assert not (root / "integration/history.json").exists()


def test_missing_daily_line_on_partial_page(tmp_path):
    root = tmp_path / "Lotto/artifacts"
    publish(root)
    directory = root / "documents/docs"
    directory.mkdir(parents=True)
    (directory / "card.json").write_text(json.dumps({"layout": {"pages": [
        {"page_no": 1, "lines": [{"line_id": "header", "text": "TIMBRATURE"},
                                 {"line_id": "extra", "text": "13 VE E 07:40"}]}
    ]}}))
    page, = command(root, "export")["pages"]
    assert all(v.get("line") != "header" for v in page["targets"].values())
    target = next(k for k, v in page["targets"].items() if v.get("line") == "extra" and v["kind"] == "date")
    row = dict(page_ref=REF, revision=page["revision"], target=target, date="2020-11-13")
    result = command(root, "ingest", batch(tmp_path, [row]))
    assert result["counts"] == {"ACCEPTED": 1}
    assert result["persisted"] == 1


def test_midnight_and_adjacent_day_duplicate(tmp_path):
    root = tmp_path / "Lotto/artifacts"
    publish(root)
    page, = command(root, "export")["pages"]
    row_ref = next(k for k, line in page["row_refs"].items() if line == "line1")
    row = dict(page_ref=REF, revision=page["revision"], target=f"new-event:{row_ref}:1",
               date=DAY, time="24:00", direction="U")
    assert command(root, "ingest", batch(tmp_path, [row]))["persisted"] == 1
    other_date = {**row, "target": "row-date:2020-11-13", "date": "2020-11-13", "time": "", "direction": ""}
    other = {**other_date, "target": "new-event:row-date:2020-11-13:1", "time": "00:00", "direction": "U"}
    result = command(root, "ingest", batch(tmp_path, [other_date, other]))
    assert result["counts"] == {"ACCEPTED": 1, "CONFLICT": 1}
    extra, counts = delivery_inputs([root], tmp_path, tmp_path)
    assert extra is None and counts[root, "card", "raw"] == 1 and not counts[root, "card", "clean"]


def test_partial_ingest_reports_and_retry(tmp_path):
    root = tmp_path / "Lotto/artifacts"
    publish(root)
    page, = command(root, "export")["pages"]
    valid = proposal(page, "event")
    bad = {**valid, "target": "invented"}
    path = batch(tmp_path, [bad, valid, valid])
    result = command(root, "validate", path)
    assert result["counts"] == {"INVALID": 1, "ACCEPTED": 1, "DUPLICATE": 1}
    assert not (root / "integration/history.json").exists()
    result = command(root, "ingest", path)
    assert result["persisted"] == 1 and result["rejected"] == 1
    assert command(root, "ingest", path)["counts"] == {"INVALID": 1, "DUPLICATE": 2}
    with (tmp_path / "integration.report/rejected.csv").open(newline="", encoding="utf-8") as handle:
        rejected, = csv.DictReader(handle)
    assert rejected["code"] == "INVALID" and rejected["target"] == "invented"
    assert command(root, "validate", tmp_path / "integration.report/rejected.csv")["rejected"] == 1


def test_dependency_conflict_order_independent(tmp_path):
    root = tmp_path / "Lotto/artifacts"
    publish(root, known_date=False)
    page, = command(root, "export")["pages"]
    period = proposal(page, "period", date="2020-11")
    other = {**period, "date": "2020-12"}
    daily = proposal(page, "date", depends_on=period["target"])
    event = proposal(page, "event", depends_on=daily["target"])
    rows = [period, other, daily, event]
    for order in (rows, list(reversed(rows))):
        result = command(root, "ingest", batch(tmp_path, order))
        assert result["counts"] == {"CONFLICT": 2, "DEPENDENCY_REJECTED": 2}
        assert result["persisted"] == 0
    assert not (root / "integration/history.json").exists()


def test_add_missing_row_and_punch(tmp_path):
    root = tmp_path / "Lotto/artifacts"
    publish(root)
    page, = command(root, "export")["pages"]
    row = dict(page_ref=REF, revision=page["revision"], target="row-date:2020-11-13",
               date="2020-11-13")
    event = {**row, "target": "new-event:row-date:2020-11-13:1",
             "date": "", "time": "08:00", "direction": "E"}
    result = command(root, "ingest", batch(tmp_path, [event, row]))
    assert result["persisted"] == 2
    assert command(root, "ingest", batch(tmp_path, [event, row]))["counts"] == {"DUPLICATE": 2}


def test_reports_cannot_be_written_inside_artifacts(tmp_path):
    root = tmp_path / "Lotto/artifacts"
    publish(root)
    page, = command(root, "export")["pages"]
    path = batch(tmp_path, [proposal(page, "event")])
    report = root / "integration" / "report"
    error = command(root, "ingest", path, "--report-dir", report, ok=False)
    assert "destinazione report esterna agli artefatti" in error
    assert not report.exists()
    assert not (root / "integration/history.json").exists()
