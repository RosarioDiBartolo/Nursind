"""Synthetic controls for omission geometry, abstention and the offline runner."""

import json
import logging
import sys
from time import sleep

import cv2
import numpy as np
import pymupdf
import pytest

from core.pipeline.fingerprints import file_digest, fingerprint
from core.pipeline.progress import progress_operation
from core.punch_coverage import missing_token_cli as cli
from core.punch_coverage.benchmarks.metrics import box_overlap
from core.punch_coverage.contract import Identity
from core.punch_coverage.missing_token_shadow import analyze


def _layout(words, *, width=240, height=160, rotation=0):
    return dict(page_no=1, width=width, height=height, rotation_ccw=rotation, words=words)


def _identity(layout, source="a" * 64):
    return Identity(
        "b" * 64,
        source,
        fingerprint(layout),
        1,
        layout["rotation_ccw"],
        layout["width"],
        layout["height"],
    )


def _word(index, text, box, confidence=0.1):
    return dict(
        zip(("x0", "y0", "x1", "y1"), box), word_index=index, text=text, confidence=confidence
    )


def _image():
    return np.full((400, 600), 255, np.uint8)


def _text(image, value, x, baseline):
    cv2.putText(image, value, (x, baseline), cv2.FONT_HERSHEY_SIMPLEX, 0.7, 0, 2)


def _run(gray, words=(), **kwargs):
    layout = _layout(list(words))
    return analyze(_identity(layout), layout, gray, 180, **kwargs)


def test_tight_box_for_missing_group_with_low_confidence_token_veto():
    gray = _image()
    _text(gray, "07:42", 45, 80)
    yy, xx = np.where(gray == 0)
    expected = (xx.min() / 600, yy.min() / 400, (xx.max() + 1) / 600, (yy.max() + 1) / 400)
    _text(gray, "15:31", 165, 80)
    _text(gray, "09:22", 45, 125)
    cv2.line(gray, (20, 98), (420, 98), 0, 1)
    cv2.line(gray, (145, 30), (145, 160), 0, 1)
    result = _run(gray, [_word(0, "blur", (62, 22, 100, 34)), _word(1, "other", (17, 40, 50, 52))])
    assert result["status"] == "CANDIDATES"
    assert result["candidate_count"] == 1
    (candidate,) = result["candidates"]
    assert box_overlap(expected, candidate["bbox"])[0] >= 0.85
    assert candidate["scope"] == "text_context"
    assert candidate["evidence"]["column_peers"] == 1
    assert candidate["evidence"]["row_peers"] == 1
    assert candidate["evidence"]["intersecting_tokens"] == 0
    assert candidate["bbox_upright_points"][0] == pytest.approx(candidate["bbox"][0] * 240)


def test_paired_small_marks_join_text_without_absorbing_adjacent_token():
    gray = _image()
    _text(gray, "E08", 45, 80)
    _text(gray, "42", 97, 80)
    _text(gray, "[888]", 132, 80)
    for y in (69, 75):
        cv2.rectangle(gray, (89, y), (91, y + 2), 0, -1)
    result = _run(gray, [_word(0, "neighbor", (52, 23, 76, 35))])
    (candidate,) = result["candidates"]
    assert candidate["evidence"]["paired_marks"]
    assert box_overlap((45 / 600, 64 / 400, 125 / 600, 82 / 400), candidate["bbox"])[0] >= 0.85


def test_blank_grid_and_short_marks_stay_indeterminate():
    gray = _image()
    assert _run(gray)["raster_status"] == "blank_raster"
    for y in (78, 105, 132):
        cv2.line(gray, (20, y), (400, y), 0, 2)
    for x in (20, 100, 250, 400):
        cv2.line(gray, (x, 50), (x, 170), 0, 2)
    cv2.circle(gray, (50, 91), 2, 0, -1)
    cv2.line(gray, (278, 112), (278, 124), 0, 1)
    result = _run(gray)
    assert result["status"] == "INDETERMINATE"
    assert result["candidates"] == []


def test_context_separates_accounting_without_inventing_punch_values():
    gray = _image()
    _text(gray, "08:40", 100, 95)
    _text(gray, "00:30", 265, 95)
    _text(gray, "PAGINA", 100, 220)
    result = _run(
        gray,
        [
            _word(0, "Entrata", (39, 12, 72, 22)),
            _word(1, "Mensa", (105, 12, 139, 22)),
            _word(2, "Totale", (39, 69, 72, 80)),
        ],
    )
    assert {c["scope"] for c in result["candidates"]} == {
        "attendance_context",
        "accounting_context",
    }
    assert sum(c["scope"] == "accounting_context" for c in result["candidates"]) == 2
    assert all(
        not {"day", "date", "clock", "time", "direction", "text"} & c.keys()
        for c in result["candidates"]
    )


def test_clipping_and_low_contrast_hold():
    gray = _image()
    _text(gray, "08:40", -5, 95)
    _text(gray, "07:42", 180, 95)
    edge = _run(gray)
    assert edge["status"] == "HOLD_LIMITATION"
    assert edge["limits"] == ["text_like_ink_at_page_edge"]
    assert edge["candidate_count"] == 1
    assert edge["candidates"][0]["bbox"][0] > 0.25
    held = _run(gray, physical_limitation="clipping")
    assert held["status"] == "HOLD_LIMITATION"
    assert not held["candidates"]
    assert _run(210 + (gray // 20))["limits"] == ["degraded_raster"]


def test_missing_or_unverified_geometry_never_treated_as_zero_tokens():
    gray = _image()
    layout = _layout([_word(0, "ocr", (10, 10, 250, 20))])
    with pytest.raises(ValueError, match="unverified_token_geometry"):
        analyze(_identity(layout), layout, gray, 180)
    identity = _identity(layout)
    layout["words"].clear()
    with pytest.raises(ValueError, match="stale_layout_content"):
        analyze(identity, layout, gray, 180)
    with pytest.raises(ValueError, match="raster_frame_mismatch"):
        analyze(_identity(layout), layout, gray.T, 180)


def _pdf_case(tmp_path):
    runs = tmp_path / "runs"
    sources = runs / "sources"
    sources.mkdir(parents=True)
    pdf = sources / "fixture.pdf"
    with pymupdf.open() as doc:
        page = doc.new_page(width=160, height=240)
        page.insert_text((60, 170), "07:42", fontsize=12, rotate=90)
        doc.save(pdf)
    digest = file_digest(pdf)
    pdf.rename(sources / (digest + ".pdf"))
    layout = _layout([], rotation=270)
    return runs, dict(sample_id="fixture", identity=vars(_identity(layout, digest)), layout=layout)


@pytest.mark.parametrize("extra", [[], ["--verbose"], ["--json"]])
def test_cli_rotated_pdf_and_partial_progress(tmp_path, extra, caplog, capsys, monkeypatch):
    runs, row = _pdf_case(tmp_path)
    missing = dict(row, sample_id="missing", identity=dict(row["identity"], source_digest="a" * 64))
    manifest = tmp_path / "input.json"
    manifest.write_text(json.dumps(dict(schema=cli.MANIFEST_SCHEMA, records=[row, missing])))
    output = runs / "diagnostics" / "report.json"
    argv = ["--runs", str(runs), "--manifest", str(manifest), "--out", str(output)]
    monkeypatch.setattr(
        cli, "progress_operation", lambda *a, **k: progress_operation(*a, **k, interval=0.01)
    )
    actual_render = cli.render

    def stalled_render(*args):
        sleep(0.05)
        return actual_render(*args)

    monkeypatch.setattr(cli, "render", stalled_render)
    monkeypatch.setattr(sys, "argv", ["missing_token_cli", *argv, *extra])
    with caplog.at_level(logging.INFO):
        assert cli.main() == 2
    report = json.loads(output.read_bytes())
    completed, failed = report["records"]
    assert completed["candidate_count"] == 1
    assert completed["identity"]["rotation_ccw"] == 270
    assert completed["raster_size"] == [600, 400]
    assert failed["error"] == "source_unavailable_or_hash_mismatch"
    assert "heartbeat" in caplog.text and "nessun elemento completato" in caplog.text
    assert "stato=partial" in caplog.text and "pubblicazione" in caplog.text
    stdout = capsys.readouterr().out
    if extra == ["--json"]:
        assert json.loads(stdout) == report
    else:
        assert stdout.count("\n") == 1 and "1 fallite" in stdout and "records" not in stdout
    assert cli.main(argv) == 1
    assert json.loads(output.read_bytes()) == report
