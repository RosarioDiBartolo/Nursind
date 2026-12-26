"""Replay historical, identity-bound readings without running OCR or changing the baseline."""

import json
from pathlib import Path
import math

from core.documents.pdf_sources import PDFSources
from core.pipeline.fingerprints import file_digest, fingerprint
from core.punch_coverage.recovery import _roi_vote
from core.punch_coverage.recovery_contract import SCHEMA, POLICY


def import_cell_checkpoint(request, layout, path, cache):
    """Reuse only an exact prior cell read; never move it to a new layout or ROI."""
    raw = json.loads(Path(path).read_bytes())
    payload = {k: v for k, v in raw.items() if k != "checkpoint_sha256"}
    if raw.get("checkpoint_sha256") != fingerprint(payload):
        raise ValueError("invalid_cell_checkpoint")
    selected = payload["selection_identity"]
    result = payload["result"]
    original = {k: v for k, v in result.items() if k != "checksum"}
    if result.get("checksum") != fingerprint(original) or result["status"] != "complete":
        raise ValueError("invalid_cell_result")
    candidate_fields = (
        "word_index",
        "original",
        "confidence",
        "bbox",
        "reason",
        "candidate_scope",
        "priority",
    )
    if selected["selection_digest"] != fingerprint(
        [{k: v[k] for k in candidate_fields} for v in result["results"]]
    ):
        raise ValueError("invalid_cell_selection")
    ident = result["identity"]
    if (
        ident != selected["identity"]
        or request.strategy != "REREAD_ROI"
        or ident["source_digest"] != request.source_digest
        or ident["page_no"] != request.page_no
        or ident["layout_digest"] != request.layout_digest
        or selected["plan_layout_revision"] != request.layout_revision
        or fingerprint(layout) != request.layout_digest
        or ident["policy"] != request.reader_version
    ):
        return None
    x, y, r, b = request.bbox
    w, h = layout["width"], layout["height"]
    points = (x * w, y * h, r * w, b * h)
    matches = [
        v
        for v in result["results"]
        if v.get("status") != "failed"
        and all(
            math.isclose(a, b, abs_tol=1e-6, rel_tol=0)
            for a, b in zip(v["bbox"], points, strict=True)
        )
    ]
    if len(matches) != 1:
        return None
    hit = matches[0]
    words = [v for v in layout["words"] if v["word_index"] == hit["word_index"]]
    if (
        len(words) != 1
        or words[0]["text"] != hit["original"]
        or any(
            not math.isclose(words[0][k], v, abs_tol=1e-6, rel_tol=0)
            for k, v in zip(("x0", "y0", "x1", "y1"), points, strict=True)
        )
    ):
        raise ValueError("cell_geometry_mismatch")
    cache.put(request.reuse_key, hit["readings"])
    return dict(
        checkpoint_digest=file_digest(path),
        request_id=request.record()["id"],
        reuse_key=request.reuse_key,
        historical_status=hit["status"],
        proposal=_roi_vote(hit["readings"]),
        live_roi_cells=0,
    )


def replay_rotation_pilot(runs, manifest, directory):
    """Compare frozen-layout and historical rotated OCR outputs, not parser admission."""
    directory = Path(directory)
    manifest = Path(manifest)
    records = {x["index"]: x for x in json.loads(manifest.read_bytes())["records"]}
    comparisons = json.loads((directory / "comparison.json").read_bytes())
    gold = {x["index"]: x for x in json.loads((directory / "visual-gold.json").read_bytes())}
    frozen = {
        x["index"]: x
        for x in json.loads((directory.parent / "rotation-frozen-layout-pilot.json").read_bytes())
    }
    output = []
    checked = {}
    for c in comparisons:
        i = c["index"]
        m = records[i]
        g = gold[i]
        old = frozen[i]
        after_file = directory / f"{i:04d}-ocr-result.json"
        image = directory / f"{i:04d}-upright.png"
        a = json.loads(after_file.read_bytes())
        if a["index"] != i or not (
            m["source_digest"] == a["source_digest"] == c["source_digest"] == old["source_digest"]
        ):
            raise ValueError("stale_rotation_source")
        if not (a["layout_revision"] == m["layout_revision"] == old["layout_revision"]):
            raise ValueError("stale_rotation_layout")
        if g["visual_sha256"] != c["visual_sha256"] or file_digest(image) != g["visual_sha256"]:
            raise ValueError("rotation_visual_digest")
        if c["frozen_variants"] != old["variants"] or a["counts"] != c["fresh_ocr_counts"]:
            raise ValueError("rotation_report_mismatch")
        if a["original_rotation"] not in (0, 90, 180, 270) or a["visual_rotation"] not in (
            0,
            90,
            180,
            270,
        ):
            raise ValueError("invalid_rotation")
        if "rotation_ccw" in a["layout"] and a["layout"]["rotation_ccw"] != a["visual_rotation"]:
            raise ValueError("rotation_frame_mismatch")
        if a["source_digest"] not in checked:
            checked[a["source_digest"]] = PDFSources(Path(runs) / "sources").resolve(
                a["source_digest"]
            )
        if checked[a["source_digest"]] is None:
            raise ValueError("rotation_source_missing")
        # Historical pilot derives layout from an explicitly rotated raster but does
        # not always persist rotation_ccw in its layout. Verify the source frame,
        # page number, and actual image dimensions instead of relabeling it.
        import pymupdf
        from PIL import Image

        page_no = int(str(m["ref"]).rsplit("#p", 1)[1])
        if a["layout"]["page_no"] != page_no:
            raise ValueError("rotation_page_mismatch")
        with pymupdf.open(checked[a["source_digest"]]) as pdf:
            page = pdf[page_no - 1]
            w, h = page.rect.width, page.rect.height
        if a["visual_rotation"] in (90, 270):
            w, h = h, w
        if abs(a["layout"]["width"] - w) > 1 or abs(a["layout"]["height"] - h) > 1:
            raise ValueError("rotation_frame_mismatch")
        with Image.open(image) as rendered:
            if (
                list(rendered.size) != a["pixel_size"]
                or abs(rendered.width / rendered.height - w / h) > 0.01
            ):
                raise ValueError("rotation_raster_mismatch")
        baseline = next(v for v in old["variants"] if v["rotation_delta"] == 0)
        if c["visual_events"] != len(g["events"]) or c["exact_lexical_events"] != len(
            g["events"]
        ) - len(c["missing"]):
            raise ValueError("rotation_gold_mismatch")
        output.append(
            dict(
                index=i,
                source_digest=a["source_digest"],
                original_layout_revision=a["layout_revision"],
                evidence_digest=file_digest(after_file),
                visual_digest=file_digest(image),
                before_parser=dict(rows=baseline["rows"], punches=baseline["punches"]),
                after_parser=dict(rows=a["counts"]["rows"], punches=a["counts"]["punches"]),
                after_lexical_upper_bound=c["exact_lexical_events"],
                visual_gold_count=c["visual_events"],
                missing_lexical=len(c["missing"]),
                extra_lexical=len(c["extra"]),
                historical_ocr_seconds=a["ocr_seconds"],
                admitted_events=0,
            )
        )
    return dict(
        schema=SCHEMA,
        policy=POLICY,
        mode="historical_rotation_replay",
        manifest_digest=file_digest(manifest),
        comparison_digest=file_digest(directory / "comparison.json"),
        pages=output,
        summary=dict(
            pages=len(output),
            before_parser_punches=sum(x["before_parser"]["punches"] for x in output),
            after_parser_punches=sum(x["after_parser"]["punches"] for x in output),
            lexical_upper_bound=sum(x["after_lexical_upper_bound"] for x in output),
            visual_gold=sum(x["visual_gold_count"] for x in output),
            historical_ocr_seconds=sum(x["historical_ocr_seconds"] for x in output),
            new_ocr_calls=0,
            admitted_events=0,
        ),
    )


def compare_crop_gold(plans, gold_path, sample_path):
    """Retrospective geometry only; gold never enters plan_page or execute_plan."""
    gold = json.loads(Path(gold_path).read_bytes())
    sample = json.loads(Path(sample_path).read_bytes())
    by_id = {x["sample_id"]: x for x in sample["records"] if "sample_id" in x}
    records = []

    def overlaps(a, b):
        intersection = max(0, min(a[2], b[2]) - max(a[0], b[0])) * max(
            0, min(a[3], b[3]) - max(a[1], b[1])
        )
        area = lambda x: (x[2] - x[0]) * (x[3] - x[1])
        return (intersection / area(a), intersection / (area(a) + area(b) - intersection))

    for g in gold["records"]:
        selected = by_id[g["sample_id"]]
        key = fingerprint([selected["lot"], selected["ref"]])
        p = plans[key]
        if (p["identity"]["source_digest"], p["identity"]["layout_revision"]) != (
            g["source_digest"],
            g["layout_revision"],
        ):
            raise ValueError("gold_geometry_mismatch")
        targets = []
        for request in p["requests"]:
            if request["strategy"] == "REREAD_ROI":
                coverage, iou = overlaps(g["bbox"], request["bbox"])
                if coverage:
                    targets.append(
                        dict(
                            request_id=request["id"],
                            coverage=coverage,
                            iou=iou,
                            estimated_pixels=request["estimated_pixels"],
                        )
                    )
        records.append(
            dict(
                sample_id=g["sample_id"],
                bbox=g["bbox"],
                clock=g["time"],
                direction=g["direction"],
                overlaps=targets,
                candidate_covered=any(x["coverage"] >= 0.5 for x in targets),
                strict_localized=any(x["iou"] >= 0.5 for x in targets),
            )
        )
    return dict(
        scope="retrospective_only",
        gold_digest=file_digest(gold_path),
        records=records,
        covered=sum(x["candidate_covered"] for x in records),
        strict=sum(x["strict_localized"] for x in records),
        total=len(records),
    )
