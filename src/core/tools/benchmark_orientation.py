"""Offline one-page comparison. Never refresh operational checkpoints."""

from collections import Counter
from dataclasses import replace
import logging
import re
from time import monotonic

import pdfplumber
import pymupdf

from core.documents.ocr import _recognize_page, recognize_page
from core.documents.ocr_options import OcrOptions
from core.documents.ocr_profile import capture_profiles, profile_page
from core.documents.ocr_structure import evidence
from core.tools.orientation_reference import score_cells, validate_grid
from core.documents.page_extraction import extract_page_record, ocr_reason
from core.drive.io_json import load_json, write_json
from core.parsing import parse_day_header
from core.pipeline.fingerprints import file_digest, fingerprint
from core.pipeline.progress import progress_operation
from core.tools.benchmark_storage import checked, location, reserve

logger = logging.getLogger(__name__)
MODES = ("native", "legacy", "adaptive", 0, 90, 180, 270)
PUNCH = re.compile(r"\b([EU])\s*((?:[01]\d|2[0-3]):[0-5]\d)\b", re.I)


def explicit_events(layout):
    """Count only explicit E/U readings on dated rows. No inferred punches."""
    result = Counter()
    for line in layout["lines"]:
        day = parse_day_header(line["text"])
        if day:
            for direction, clock in PUNCH.findall(line["text"]):
                result[f"{day[0]:02} {direction.upper()}{clock}"] += 1
    return result


def metrics(layout, page, truth):
    words = layout["words"]
    data = evidence(
        {**layout, "words": [dict(w, confidence=w.get("confidence") or 0) for w in words]}
    )
    if not any(w.get("confidence") is not None for w in words):
        data["median"] = None
    angle = layout.get("rotation_ccw", 0)
    width, height = (page.height, page.width) if angle in (90, 270) else (page.width, page.height)
    x, y = map(float, page.bbox[:2])
    outside = sum(
        not (
            x - 0.01 <= w["x0"] <= w["x1"] <= x + width + 0.01
            and y - 0.01 <= w["y0"] <= w["y1"] <= y + height + 0.01
        )
        for w in words
    )
    events = explicit_events(layout)
    scores = None
    if truth is not None:
        expected = Counter(truth)
        scores = dict(
            correct=sum((events & expected).values()),
            missed=sum((expected - events).values()),
            extra=sum((events - expected).values()),
        )
    return dict(
        **data,
        rows=len(layout["lines"]),
        words=len(words),
        rotation_ccw=angle,
        dimensions_match=abs(layout["width"] - width) < 0.01
        and abs(layout["height"] - height) < 0.01,
        outside_boxes=outside,
        layout_revision=fingerprint(layout),
        explicit_events=sum(events.values()),
        scores=scores,
    )


def measure_mode(mode, page, native, options, truth, grid=None):
    start = monotonic()
    with capture_profiles() as profiles:
        try:
            if mode == "native":
                record = extract_page_record(
                    page,
                    min_normal_score=0.72,
                    min_score_delta=0.08,
                    ocr=replace(options, enabled=False),
                    mupdf_page=native,
                )
                if record["metadata"]["error"]:
                    raise ValueError("Native extraction failed")
                layout = record["layout"]
                details = dict(
                    method=record["metadata"]["method"],
                    quality=record["metadata"]["selected_quality"],
                    ocr_reason=ocr_reason(page, record["text"], layout, options, 0.72),
                )
            else:
                if isinstance(mode, int):
                    with profile_page(page.page_number):
                        layout = _recognize_page(page, options, benchmark_angle=mode)
                else:
                    layout = recognize_page(page, replace(options, orientation_strategy=mode))
                details = dict(method="ocr", engine=layout["ocr_engine"])
            result = dict(
                status="partial" if layout.get("ocr_optional_failures") else "success",
                cell_scores=score_cells(layout, grid),
                **details,
                **metrics(layout, page, truth),
            )
        except (RuntimeError, ValueError, OSError) as exc:
            logger.warning("Orientation | mode=%s failed (%s)", mode, type(exc).__name__)
            result = dict(status="failed", error=type(exc).__name__)
    profile = profiles.get(page.page_number, {})
    return dict(
        mode=str(mode),
        elapsed_seconds=monotonic() - start,
        inferences=profile.get("inferences", 0),
        profile=profile,
        **result,
    )


def orientation(root, name, manifest, *, automatic_only=False):
    modes = ("legacy", "adaptive") if automatic_only else MODES
    with progress_operation("Benchmark | orientation | one page", total=len(modes)) as progress:
        progress.set_activity("verify local input")
        case = load_json(str(manifest))
        pdf = checked(manifest.resolve().parent, case["pdf"], case["sha256"])
        number = case["page"]
        truth = case.get("explicit_events")
        grid = validate_grid(case.get("grid"))
        if truth is not None and (
            not isinstance(truth, list)
            or any(
                not re.fullmatch(r"(?:0[1-9]|[12]\d|3[01]) [EU](?:[01]\d|2[0-3]):[0-5]\d", item)
                for item in truth
            )
        ):
            raise ValueError("Invalid explicit event reference")
        options = replace(
            OcrOptions(**case.get("ocr", {})), enabled=True, auto_orient=True, fallback=False
        )
        results = []
        with pdfplumber.open(pdf, pages=[number]) as doc, pymupdf.open(pdf) as native:
            if type(number) is not int or not 1 <= number <= len(native):
                raise ValueError("Invalid page")
            page = doc.pages[0]
            report = reserve(location(root, "orientation", name)) / "summary.json"
            for mode in modes:
                progress.set_activity(f"page {number} mode {mode}")
                logger.info("Orientation | page=%d mode=%s dpi=%d", number, mode, options.dpi)
                results.append(measure_mode(mode, page, native[number - 1], options, truth, grid))
                progress.advance()
            failed = sum(r["status"] == "failed" for r in results)
            partial = sum(r["status"] == "partial" for r in results)
            status = (
                "failed"
                if failed == len(results)
                else "partial"
                if failed or partial
                else "success"
            )
            summary = dict(
                status=status,
                page=number,
                pdf_rotation=page.rotation,
                manifest_sha256=file_digest(manifest),
                reference_revision=fingerprint(grid) if grid else None,
                pdf_sha256=case["sha256"],
                engine=options.engine,
                dpi=options.dpi,
                preprocess=options.preprocess,
                succeeded=len(results) - failed - partial,
                failed=failed,
                partial=partial,
                report=str(report),
                results=results,
            )
            write_json(str(report), summary)
            progress.finish(status=status, details=outcome(summary))
            return summary


def outcome(summary):
    return " | ".join(
        f"{key}={summary[key]}"
        for key in ("status", "page", "succeeded", "partial", "failed", "report")
    )
