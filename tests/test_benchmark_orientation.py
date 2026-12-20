"""D1 offline fixtures, including rotation applied by the PDF renderer."""

import json
import logging
from pathlib import Path
import time

import pdfplumber
import pymupdf
import pytest

from core.documents import rapid_ocr, ocr
from core.documents.ocr_options import OcrOptions
from core.documents.ocr_profile import capture_profiles
from core.pipeline.fingerprints import file_digest
from core.pipeline.progress import progress_operation
from core.tools import benchmark_orientation as bench


def fixture(tmp_path, rotation=0):
    pdf = tmp_path / "test.pdf"
    with pymupdf.open() as doc:
        page = doc.new_page(width=320, height=180)
        page.draw_rect((10, 20, 30, 40), fill=(0, 0, 0))
        page.insert_text((50, 85), "1 lun E08:00 U14:00")
        page.set_rotation(rotation)
        doc.save(pdf)
    manifest = tmp_path / "case.json"
    manifest.write_text(
        json.dumps(
            dict(
                pdf=pdf.name,
                page=1,
                sha256=file_digest(pdf),
                ocr=dict(dpi=72, deskew=False, preprocess=False, region_ocr=False),
                explicit_events=["01 E08:00", "01 U14:00"],
            )
        )
    )
    return manifest


def reading(image, options, **kwargs):
    return rapid_ocr.layout_from_readings(
        [("1 lun E08:00", [(5, 5), (100, 5), (100, 16), (5, 16)], 0.95)],
        image_size=image.size,
        **kwargs,
    )


@pytest.mark.parametrize("rotation", [0, 90, 180, 270])
def test_pdf_rotation_and_overlay(tmp_path, monkeypatch, rotation):
    case = fixture(tmp_path, rotation)
    observed = []

    def engine(image, options, **kwargs):
        observed.append((image.size, image.convert("L").getpixel((20, 30))))
        return reading(image, options, **kwargs)

    monkeypatch.setattr(rapid_ocr, "recognize", engine)
    monkeypatch.setattr(ocr, "likely_sideways", lambda image: False)
    result = bench.orientation(tmp_path, "angles", case)
    assert result["succeeded"] == 7 and result["pdf_rotation"] == rotation
    assert len(observed) == 6
    native, legacy, adaptive, *forced = result["results"]
    assert native["inferences"] == 0 and native["median"] is None
    assert legacy["profile"]["retry_blockers"] == ["sparse_words", "high_median"]
    assert adaptive["rotation_ccw"] == legacy["rotation_ccw"] == 0
    assert legacy["scores"] == dict(correct=1, missed=1, extra=0)
    for (size, pixel), mode in zip(observed[2:], forced, strict=True):
        angle = int(mode["mode"])
        assert size == ((320, 180) if (angle - rotation) % 180 == 0 else (180, 320))
        assert (pixel < 50) == (angle == rotation)
        assert mode["rotation_ccw"] == angle and mode["dimensions_match"]
        assert mode["outside_boxes"] == 0 and mode["inferences"] == 1
    assert json.loads(Path(result["report"]).read_text()) == result
    with pytest.raises(FileExistsError):
        bench.orientation(tmp_path, "angles", case)
    (tmp_path / "test.pdf").write_bytes(b"changed")
    with pytest.raises(ValueError):
        bench.orientation(tmp_path, "changed", case)


def test_partial_and_stall(tmp_path, monkeypatch, caplog):
    case = fixture(tmp_path)

    def engine(image, options, **kwargs):
        if image.width < image.height:
            raise ocr.OcrError("sensitive text")
        time.sleep(0.04)
        return reading(image, options, **kwargs)

    monkeypatch.setattr(rapid_ocr, "recognize", engine)
    monkeypatch.setattr(ocr, "likely_sideways", lambda image: False)
    monkeypatch.setattr(
        ocr, "progress_operation", lambda *a, **kw: progress_operation(*a, **kw, interval=0.01)
    )
    with caplog.at_level(logging.INFO):
        result = bench.orientation(tmp_path, "failed", case)
    assert result["status"] == "partial" and result["failed"] == 2
    assert "heartbeat" in caplog.text and "stato=partial" in caplog.text
    assert "sensitive text" not in caplog.text + json.dumps(result)


@pytest.mark.parametrize("days", [0, 2, 6])
def test_sideways_preview_requires_attendance(tmp_path, monkeypatch, days):
    fixture(tmp_path)

    def engine(image, options, **kwargs):
        lines = (
            ["1 lun", "2 mar", "3 mer", "4 gio", "5 ven", "6 sab"][:days]
            if image.width < image.height
            else []
        )
        items = [
            (text, [(10, y), (40, y), (40, y + 8), (10, y + 8)], 0.9)
            for y, text in enumerate(lines or ["riepilogo"], start=1)
            for y in [y * 16]
        ]
        return rapid_ocr.layout_from_readings(items, image_size=image.size, **kwargs)

    monkeypatch.setattr(rapid_ocr, "recognize", engine)
    monkeypatch.setattr(ocr, "likely_sideways", lambda image: True)
    with pdfplumber.open(tmp_path / "test.pdf") as doc, capture_profiles() as profiles:
        result = ocr.recognize_page(
            doc.pages[0], OcrOptions(dpi=72, deskew=False, region_ocr=False)
        )
    assert result.get("rotation_ccw", 0) == (90 if days == 6 else 0)
    assert profiles[1]["orientation_decisions"][0]["reason"] == (
        "accepted" if days == 6 else "insufficient_structure_or_gain"
    )


@pytest.mark.parametrize("flag", ["", "--verbose", "--json"])
def test_orientation_cli(tmp_path, monkeypatch, capsys, flag):
    monkeypatch.syspath_prepend(str(Path("src/scripts").resolve()))
    import benchmark

    monkeypatch.setattr(rapid_ocr, "recognize", reading)
    monkeypatch.setattr(ocr, "likely_sideways", lambda image: False)
    case = fixture(tmp_path)
    args = ["--root", str(tmp_path), "orientation", "--manifest", str(case), "--name", "cli"]
    assert benchmark.main(args + ([flag] if flag else [])) == 0
    out = capsys.readouterr().out
    if flag == "--json":
        assert len(json.loads(out)["results"]) == 7
    else:
        assert len(out.splitlines()) == 1 and "succeeded=7" in out and "results" not in out


def test_grid_scores_no_duplicate_credit():
    from core.tools.orientation_reference import score_cells, validate_grid

    grid = validate_grid(
        dict(
            rotation_ccw=270,
            entry_x=50,
            exit_x=80,
            row_step=10,
            first_y=20,
            rows=[["08:00", "24:00"], [None, None]],
        )
    )
    words = [
        dict(x0=x - 3, x1=x + 3, y0=18, y1=22, text=value)
        for x, value in [(50, "08:00"), (80, "24:00"), (80, "24:00")]
    ]
    layout = dict(words=words, rotation_ccw=270)
    assert score_cells(layout, grid) == dict(
        aligned=True, correct=1, expected=2, extra=2, missed=1, ambiguous=1
    )
    assert score_cells(dict(layout, rotation_ccw=90), grid)["correct"] == 0
    with pytest.raises(ValueError):
        validate_grid(dict(grid, rows=[["08:01", "24:11"]]))


def test_automatic_only(tmp_path, monkeypatch):
    monkeypatch.setattr(rapid_ocr, "recognize", reading)
    monkeypatch.setattr(ocr, "likely_sideways", lambda image: False)
    result = bench.orientation(tmp_path, "repeat", fixture(tmp_path), automatic_only=True)
    assert [row["mode"] for row in result["results"]] == ["legacy", "adaptive"]


@pytest.mark.parametrize("strategy", ["legacy", "adaptive"])
def test_cropped_days_accept_repeated_headers_only(tmp_path, monkeypatch, strategy):
    from core.documents.ocr_structure import evidence, rotation_improves

    fixture(tmp_path)

    def table(kwargs, image):
        tokens = [("Cartellino", 10, 10)]
        tokens += [
            (f"{label}{1 + i // 2}", 10 + i * 25, 25) for i, label in enumerate(["Ent", "Usc"] * 3)
        ]
        tokens += [("08:00", 10 + i * 25, y) for y in (40, 55) for i in range(6)]
        return rapid_ocr.layout_from_readings(
            [
                (text, [(x, y), (x + 18, y), (x + 18, y + 7), (x, y + 7)], 0.99)
                for text, x, y in tokens
            ],
            image_size=image.size,
            **kwargs,
        )

    def engine(image, options, **kwargs):
        if image.size == (180, 320) and image.convert("L").getpixel((150, 20)) < 50:
            return table(kwargs, image)
        return reading(image, options, **kwargs)

    monkeypatch.setattr(rapid_ocr, "recognize", engine)
    monkeypatch.setattr(ocr, "likely_sideways", lambda image: True)
    monkeypatch.setattr(ocr, "sideways_candidates", lambda image: ((90, 270), "ambiguous", False))
    with pdfplumber.open(tmp_path / "test.pdf") as doc, capture_profiles() as profiles:
        result = ocr.recognize_page(
            doc.pages[0],
            OcrOptions(dpi=72, deskew=False, region_ocr=False, orientation_strategy=strategy),
        )
    assert result["rotation_ccw"] == 270
    profile = profiles[1]
    assert [d["angle"] for d in profile["orientation_decisions"]] == [90, 270, 270]
    assert profile["inferences"] == 3
    data = evidence(result)
    empty = evidence(dict(words=[], lines=[]))
    assert data["days"] == 0 and data["punch_pairs"] == 3
    for changes in (
        dict(title=False),
        dict(punch_pairs=0, clocks=95, median=99.99),
        dict(median=50),
        dict(clocks=5),
    ):
        assert not rotation_improves(empty, dict(data, **changes))
    for changes in (dict(labels=2), dict(days=6), dict(clocks=11)):
        assert not rotation_improves(dict(empty, **changes), data)
