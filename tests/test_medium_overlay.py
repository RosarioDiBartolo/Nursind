"""Synthetic extraction and sealed approval only. No live campaign paths or files."""

from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path

import pytest

from core.events.extraction.ocr_recovery_overlay import SCHEMA
from core.pipeline.fingerprints import fingerprint
from core.workspace import medium_overlay as overlay


@pytest.fixture
def case(monkeypatch):
    lot = "block/lot/artifacts"
    root = Path.cwd() / "runs" / lot
    path = root / "documents/docs/test.json"
    registry = root / "ocr_recovery/approved.json"
    sha = "a" * 64
    box = [1, 2, 31, 8]
    word = dict(word_index=0, line_id="l", x0=1, y0=2, x1=31, y1=8, text="E07:10", confidence=.7)
    line = dict(line_id="l", word_indices=[0], x0=1, y0=2, x1=31, y1=8, text=word["text"])
    page = dict(page_no=1, width=100, height=70, rotation_ccw=90, words=[word], lines=[line])
    source = dict(source=dict(file_id="file"), extraction=dict(source_sha256=sha),
                  layout=dict(pages=[page, dict(page_no=2)]))
    identity = dict(lot=lot, file_id="file", document="docs/test.json", source_digest=sha,
                    page_no=1, layout_digest=fingerprint(page))
    entry = dict(identity=identity, word_index=0, original=word["text"], bbox=box, proposed="E07:10",
                 kind="corroborated", clock_confidence=.95, review_ref="approved")
    report = dict(schema=SCHEMA, lot=lot, edits=[entry, dict(entry, identity=dict(identity, page_no=2))])
    files = {path: source, registry: report}
    monkeypatch.setattr(Path, "resolve", lambda p, **kw: p)
    monkeypatch.setattr(Path, "is_file", lambda p: p in files)
    monkeypatch.setattr(Path, "read_bytes", lambda p: json.dumps(files[p]).encode())
    monkeypatch.setattr(overlay, "file_digest", lambda p: sha256(p.read_bytes()).hexdigest())
    layout = deepcopy(page)
    layout["words"][0].update(confidence=.95, ocr_recovery=dict(
        kind="corroborated", original_text="E07:10", original_confidence=.7, proposed="E07:10",
        clock_confidence=.95, review_ref="approved"))
    args = dict(path=path, lot=lot, sha=sha, number=1, layout=layout, cache={})
    return args, source, report


@pytest.mark.parametrize("visual", [False, True])
def test_exact_replay_does_not_change_any_source(case, visual):
    args, source, report = case
    layout = args["layout"]
    if visual:
        edit = dict(kind="visual_change", proposed="E07:11")
        report["edits"][0].update(edit)
        layout["words"][0]["ocr_recovery"].update(edit)
        layout["words"][0]["text"] = layout["lines"][0]["text"] = "E07:11"
    original = deepcopy((source, report, layout))
    assert overlay.overlay_revision(**args) == fingerprint(layout)
    assert overlay.overlay_revision(**args) == fingerprint(layout)
    assert (source, report, layout) == original


@pytest.mark.parametrize("issue", [
    "lot", "file_id", "source_digest", "page_no", "layout_digest", "document", "schema", "kind",
    "foreign_source", "duplicate_edit", "duplicate_page", "duplicate_word", "bbox", "original", "direction",
    "rotation", "dimension", "position", "line", "confidence", "approval", "missing", "no_change", "escape",
    "changed_file", "changed_registry", "wrong_type", "stale_review",
])
def test_rejects_an_unproven_overlay_or_changed_cache(case, issue):
    args, source, report = case
    entry = report["edits"][0]
    layout = args["layout"]
    if issue in {"changed_file", "changed_registry"}:
        overlay.overlay_revision(**args)
        (source if issue == "changed_file" else report)["after"] = True
    elif issue in entry["identity"]:
        entry["identity"][issue] = "foreign"
    elif issue == "schema":
        report["schema"] = "old"
    elif issue == "kind":
        entry["kind"] = "unchecked"
    elif issue == "foreign_source":
        source["extraction"]["source_sha256"] = "b" * 64
    elif issue == "duplicate_edit":
        report["edits"].append(entry)
    elif issue == "duplicate_page":
        source["layout"]["pages"].append(source["layout"]["pages"][0])
    elif issue == "duplicate_word":
        words = source["layout"]["pages"][0]["words"]
        words.append(words[0])
    elif issue == "bbox":
        entry["bbox"][0] += 1
    elif issue == "original":
        entry["original"] = "U07:10"
    elif issue == "direction":
        entry["proposed"] = "U07:10"
    elif issue == "rotation":
        layout["rotation_ccw"] = 0
    elif issue == "dimension":
        layout["width"] += 1
    elif issue == "position":
        layout["words"][0]["x0"] += 1
    elif issue == "line":
        layout["lines"][0]["word_indices"] = []
    elif issue == "confidence":
        layout["words"][0]["confidence"] = .9
    elif issue == "approval":
        entry["review_ref"] = ""
    elif issue == "missing":
        report["edits"].pop(0)
    elif issue == "no_change":
        args["layout"] = deepcopy(source["layout"]["pages"][0])
    elif issue == "escape":
        args["path"] = args["path"].parents[1] / "docs" / ".." / "test.json"
    elif issue == "wrong_type":
        entry["word_index"] = False
    elif issue == "stale_review":
        layout["words"][0]["ocr_recovery"]["review_ref"] = "other"
    else:
        raise AssertionError(issue)
    with pytest.raises(ValueError, match=r"^overlay_[a-z]+$"):
        overlay.overlay_revision(**args)
