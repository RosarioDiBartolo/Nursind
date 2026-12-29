import importlib
import json
from pathlib import Path
import sqlite3
import sys

import pytest

from core.pipeline.fingerprints import fingerprint
from core.workspace import document_blind as blind, document_pass as work
from core.workspace.document_expectations import additions, trace_page
from test_analysis_expectations import page_fixture


def event(i):
    return dict(
        type="event",
        id=str(i),
        anchor={"line_ids": ["r3"], "word_indices": [2], "boxes": [[0.225, 0.3, 0.275, 0.34]]},
        value=dict(date="2024-01-03", event_time_hhmm="07:22", event_kind="E"),
    )


def test_disjoint_union_only():
    old = dict(entities=[event(1)])
    page = dict(entities=[event(2), event(3)])
    assert additions(old, {"published": old}) == []
    (extra,) = additions(old, {"published": page, "medium": page})
    assert extra["extra"] == 1 and extra["status"] == "HOLD_DUPLICATE"
    assert len(extra["evidence"]) == 2


def test_blind_one_to_one():
    b = (0, 0, 0.2, 0.3)
    assert blind.match([b, b], [b, b]) == 1
    assert blind.match([b], [(0.2, 0, 0.4, 0.3)]) == 0


def fixture():
    p = page_fixture("UNIQUE_CLOCK")
    layout = p["integration_context"]["spatial_context"]
    layout.update(
        page_no=1,
        lines=[
            dict(
                line_id="r3",
                text="UNIQUE_CLOCK",
                word_indices=[1, 2, 3, 4, 5],
                x0=5,
                x1=320,
                y0=60,
                y1=68,
            )
        ],
    )
    p["diagnostics"]["layout_revision"] = p["geometry"]["layout_revision"] = fingerprint(layout)
    p["integration_context"]["page"]["page_no"] = 1
    p["entities"].append(event(5))
    return p


def test_blind_input_and_controls():
    page = fixture()
    before = fingerprint(page)
    masked = blind.scrub(page, {2}, {"r3"})
    assert "UNIQUE_CLOCK" not in json.dumps(masked)
    assert not masked["entities"] and not masked["gaps"]
    metrics = blind.trials(page, None, True)
    assert metrics["simulated_pages"] == 1
    for kind in ("time", "date", "row"):
        assert metrics[kind + "_new_pages"] == 1
        assert metrics[kind + "_new_missed"] + metrics[kind + "_new_localized"] == 1
    assert fingerprint(page) == before


def test_no_cross_frame_coverage():
    p = fixture()
    other = dict(p, geometry=dict(p["geometry"], layout_revision="other"))
    report = trace_page("lot", p, other, lambda *_: "HOLD", [])
    assert report["comparison"] == "source_only"
    assert report["status"] == "ANALYZED_FROZEN_EVIDENCE"


@pytest.fixture
def cli(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).parents[1] / "src/scripts"))
    return importlib.import_module("document_pass")


@pytest.mark.parametrize("flags", [[], ["--verbose"], ["--json"]])
def test_modes(cli, flags, monkeypatch, capsys):
    monkeypatch.setattr(cli, "setup_logging", lambda *a, **k: None)
    monkeypatch.setattr(sys, "argv", ["document_pass", "folder", *flags])
    monkeypatch.setattr(
        cli,
        "execute",
        lambda *a: dict(
            status="PARTIAL",
            documents=1,
            totals={"refs": 2},
            failed=1,
            output="dir",
            detail="extra",
        ),
    )
    assert cli.main() == 1
    out = capsys.readouterr().out
    assert ("extra" in out) == ("--json" in flags)


def test_atomic_resume_and_retry(cli, monkeypatch, tmp_path):
    folder = tmp_path / "diagnostics" / "plan"
    folder.mkdir(parents=True)
    doc = str(tmp_path / "handle.json")
    Path(doc).write_text("input")
    with sqlite3.connect(tmp_path / ".workspace.sqlite") as db:
        db.execute("create table metadata(key,value)")
        db.execute("insert into metadata values('revision',1)")
        db.execute("create table lots(id,manifest)")
        db.execute(
            "insert into lots values('lot',?)", (json.dumps({"document_hashes": {doc: "hash"}}),)
        )
    batch = [
        dict(lot="lot", doc=doc, ref="ref", sha="abc", page=1, blind=False, medium_present=False)
    ]
    monkeypatch.setattr(work, "inventory", lambda *_: ([batch, [dict(batch[0], doc="other")]], {}))
    monkeypatch.setattr(work.medium, "archive_index", lambda *_: (tmp_path, {}, {}))
    monkeypatch.setattr(cli, "cohort", lambda *_: ({}, set()))
    monkeypatch.setattr(work, "regional", lambda *_: {})
    calls = []

    def document(*args):
        calls.append(True)
        if len(calls) == 1:
            raise ValueError("hold")
        return [dict(validation={}, diagnostic=False, proposals=[], traces={})]

    monkeypatch.setattr(work, "document", document)

    def run():
        with cli.progress_operation("fixture") as op:
            return cli.execute(folder, 1, op)

    assert run()["failed"] == 1
    assert run()["reused"] == 0
    assert run()["reused"] == 1
    Path(doc).write_text("changed")
    assert run()["reused"] == 0 and len(calls) == 3
