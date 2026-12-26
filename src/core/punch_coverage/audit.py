"""Bounded, read-only validation with one new diagnostic artifact and safe progress logs."""

from collections import Counter
import json
import logging
import os
import re
import sqlite3
import zlib
from pathlib import Path
from tempfile import NamedTemporaryFile

import cv2

from core.documents.pdf_sources import PDFSources
from core.pipeline.fingerprints import fingerprint, code_digest
from core.pipeline.progress import progress_operation
from core.punch_coverage.contract import SCHEMA, POLICY
from core.punch_coverage.snapshot import snapshot
from core.punch_coverage.evaluation import evaluate
from core.punch_coverage.validation import validate
from core.punch_coverage.visual import render, DPI

logger = logging.getLogger(__name__)


def _select(sample, indices):
    if (
        not isinstance(sample, dict)
        or type(sample.get("revision")) is not int
        or not isinstance(sample.get("records"), list)
    ):
        raise ValueError("invalid_manifest")
    subset = []
    for n, record in enumerate(sample["records"]):
        if not isinstance(record, dict) or not all(
            isinstance(record.get(k), str) and record[k] for k in ("lot", "ref", "source_digest")
        ):
            raise ValueError("invalid_record")
        index = record.get("index", n)
        if indices is not None and index not in indices:
            continue
        # The detector receives only source keys. Never pass labels, hints or reference clocks.
        row = {k: record[k] for k in ("lot", "ref", "source_digest")}
        row["index"] = index
        row["layout_revision"] = record.get("layout_revision")
        if "sample_id" in record:
            if not re.fullmatch(r"[A-Za-z0-9_-]{1,48}", record["sample_id"]):
                raise ValueError("invalid_sample_id")
            row["sample_id"] = record["sample_id"]
        subset.append(row)
    keys = set()
    for r in subset:
        if type(r["index"]) is not int or r["index"] < 0:
            raise ValueError("invalid_index")
        keys.add((r["lot"], r["ref"]))
    chosen = {r["index"] for r in subset}
    if (
        len(keys) != len(subset)
        or len(chosen) != len(subset)
        or indices is not None
        and chosen != indices
    ):
        raise ValueError("ambiguous_selection")
    if not 1 <= len(subset) <= 64:
        raise ValueError("sample_size_1_to_64")
    return subset


def _output(runs, out):
    root = (runs / "diagnostics").resolve()
    target = out.resolve()
    if (
        root != runs.resolve() / "diagnostics"
        or not target.is_relative_to(root)
        or target.suffix != ".json"
        or target.exists()
        or out.is_symlink()
        or any(":" in part for part in target.relative_to(root).parts)
    ):
        raise ValueError("require_new_diagnostics_json")
    return target


def _publish(out, report):
    out.parent.mkdir(exist_ok=True, parents=True)
    temp = NamedTemporaryFile(mode="w", encoding="utf-8", dir=out.parent, delete=False)
    try:
        with temp:
            json.dump(report, temp, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
            temp.flush()
            os.fsync(temp.fileno())
        # Do not overwrite another run racing publication.
        os.link(temp.name, out)
    finally:
        Path(temp.name).unlink(missing_ok=True)


def _page(runs, revision, selection, progress):
    index = selection["index"]
    progress.set_activity(f"pagina {index} | snapshot")
    identity, layout, stages = snapshot(runs, revision, selection)
    progress.set_activity(f"pagina {index} | verifica PDF e raster")
    store = PDFSources(runs / "sources")
    path = store.resolve(identity.source_digest)
    gray = None
    blank_verified = False
    dpi = None
    reason = "source_missing_or_invalid"
    if path:
        try:
            gray, blank_verified, dpi = render(path, identity)
        except (ValueError, RuntimeError, OSError) as exc:
            reason = (
                str(exc)
                if str(exc) in ("render_budget", "frame_mismatch", "invalid_page")
                else "render_" + type(exc).__name__
            )
        if store.resolve(identity.source_digest) != path:
            raise ValueError("source_changed")
    progress.set_activity(f"pagina {index} | confronto visivo e semantico")
    result = validate(identity, layout, stages, gray, blank_verified=blank_verified)
    if gray is None:
        result["limits"].append(reason)
    partial = bool(set(result["limits"]) - {"no_tokens"})
    return dict(index=index, dpi=dpi, status="partial" if partial else "ok", **result)


def audit(runs, sample_path, indices, out, reference=None):
    target = _output(runs, out)
    sample = json.loads(sample_path.read_bytes())
    selected = _select(sample, indices)
    revision = sample["revision"]
    records = []
    counts = Counter(ok=0, partial=0, failed=0)
    with progress_operation(f"Copertura shadow | revisione {revision}", total=len(selected)) as op:
        for r in selected:
            try:
                result = _page(runs, revision, r, op)
            except (
                KeyError,
                ValueError,
                TypeError,
                OSError,
                RuntimeError,
                zlib.error,
                sqlite3.Error,
                cv2.error,
            ) as exc:
                result = dict(index=r["index"], status="failed", error=type(exc).__name__)
                if isinstance(exc, ValueError) and str(exc) in {
                    "workspace_revision",
                    "missing_page",
                    "stale_page_identity",
                    "stale_effective",
                    "layout_frame_mismatch",
                    "source_changed",
                    "invalid_frame",
                    "invalid_digest",
                }:
                    result["error"] = str(exc)
            if "sample_id" in r:
                result["sample_id"] = r["sample_id"]
            counts[result["status"]] += 1
            records.append(result)
            if result["status"] != "ok":
                logger.warning(
                    "pagina %d | %s | %s",
                    r["index"],
                    result["status"],
                    result.get("error", result.get("limits")),
                )
            op.advance()
            logger.info(
                "Campione | %d/%d | ok=%d parziali=%d fallite=%d",
                op.done,
                op.total,
                counts["ok"],
                counts["partial"],
                counts["failed"],
            )
            logger.debug("pagina %d | esiti %s", r["index"], dict(counts))
        status = (
            "failed"
            if counts["failed"] == len(selected)
            else "partial"
            if counts["ok"] != len(selected)
            else "success"
        )
        report = dict(
            schema=SCHEMA,
            policy=POLICY,
            revision=revision,
            mode="shadow",
            max_dpi=DPI,
            implementation=code_digest(Path(__file__).parent.glob("*.py")),
            selection_digest=fingerprint(selected),
            status=status,
            counts=dict(counts),
            records=records,
        )
        if reference is not None:
            op.set_activity("valutazione retrospettiva")
            report["evaluation"] = evaluate(report, json.loads(reference.read_bytes()))
            metrics = report["evaluation"]
            logger.info(
                "Riferimento | omissioni note=%d | supporto=%s | pagine segnalate senza omissioni note=%d",
                metrics["missing"],
                metrics["support"],
                metrics["flagged_without_known_missing"],
            )
        op.set_activity("pubblicazione diagnostica")
        _publish(target, report)
        op.finish(status=status, details=f"{dict(counts)} | {target}")
    return report
