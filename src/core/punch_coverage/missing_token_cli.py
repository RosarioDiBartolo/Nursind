"""Replay explicitly pinned local layouts and PDFs in a bounded shadow run."""

import argparse
from collections import Counter
import json
import logging
import os
from pathlib import Path
import re
from tempfile import NamedTemporaryFile
from time import monotonic

import cv2
import pymupdf

from core.documents.pdf_sources import PDFSources
from core.drive.logging_utils import setup_logging
from core.pipeline.fingerprints import code_digest, fingerprint
from core.pipeline.progress import progress_operation
from core.punch_coverage.contract import Identity
from core.punch_coverage.missing_token_shadow import POLICY, analyze
from core.punch_coverage.visual import render

logger = logging.getLogger(__name__)
MANIFEST_SCHEMA = "nursind.missing_token_shadow.input.v1"
MAX_INPUT_BYTES = 16_000_000
MAX_PDF_BYTES = 128 * 1024 * 1024
MAX_PAGES = 32


def _read_manifest(path):
    with path.open("rb") as handle:
        raw = handle.read(MAX_INPUT_BYTES + 1)
    if len(raw) > MAX_INPUT_BYTES:
        raise ValueError("manifest_byte_budget")
    manifest = json.loads(raw)
    records = manifest["records"]
    if manifest["schema"] != MANIFEST_SCHEMA or not isinstance(records, list):
        raise ValueError("invalid_manifest")
    if not 1 <= len(records) <= MAX_PAGES:
        raise ValueError("sample_size_1_to_32")
    ids = set()
    for row in records:
        sample_id = row["sample_id"]
        if not re.fullmatch(r"[a-zA-Z0-9_-]{1,48}", sample_id) or sample_id in ids:
            raise ValueError("invalid_or_duplicate_sample_id")
        ids.add(sample_id)
    return records, fingerprint(manifest)


def _target(runs, out):
    root = runs.resolve() / "diagnostics"
    target = out.resolve()
    if (
        root.resolve() != root
        or not target.is_relative_to(root)
        or target.suffix != ".json"
        or target.exists()
        or out.is_symlink()
        or any(":" in p for p in target.relative_to(root).parts)
    ):
        raise ValueError("require_new_diagnostics_json")
    return target


def _publish(target, report):
    target.parent.mkdir(parents=True, exist_ok=True)
    temp = NamedTemporaryFile(mode="w", encoding="utf-8", dir=target.parent, delete=False)
    try:
        with temp:
            json.dump(report, temp, ensure_ascii=False, allow_nan=False, indent=2)
            temp.flush()
            os.fsync(temp.fileno())
        if os.name == "nt":
            # Windows rename is atomic within the volume and rejects an existing target.
            os.rename(temp.name, target)
        else:
            os.link(temp.name, target)
    finally:
        Path(temp.name).unlink(missing_ok=True)


def _page(store, row, op):
    identity = Identity(**row["identity"])
    op.set_activity("verifica SHA PDF e rendering locale")
    source = store.path(identity.source_digest)
    if not source.is_file() or source.is_symlink():
        raise ValueError("source_unavailable_or_hash_mismatch")
    if source.stat().st_size > MAX_PDF_BYTES:
        raise ValueError("pdf_byte_budget")
    path = store.resolve(identity.source_digest)
    if path is None:
        raise ValueError("source_unavailable_or_hash_mismatch")
    gray, _, dpi = render(path, identity)
    if store.resolve(identity.source_digest) != path:
        raise ValueError("source_changed")
    op.set_activity("segmentazione glifi e confronto geometrico con layout congelato")
    return analyze(
        identity, row["layout"], gray, dpi, physical_limitation=row.get("physical_limitation")
    )


def run(runs, manifest, out):
    target = _target(runs, out)
    store = PDFSources(runs / "sources")
    started = monotonic()
    with progress_operation("OCR senza token shadow | lettura campione") as read_op:
        rows, manifest_digest = _read_manifest(manifest)
        read_op.finish(details=f"pagine={len(rows)} | manifest={manifest_digest[:12]}")

    counts = Counter(succeeded=0, failed=0, held=0, skipped=0, retried=0)
    results = []
    with progress_operation(
        f"OCR senza token shadow | {manifest_digest[:12]}", total=len(rows)
    ) as op:
        for row in rows:
            page_start = monotonic()
            try:
                result = _page(store, row, op)
            except (
                OSError,
                ValueError,
                RuntimeError,
                TypeError,
                KeyError,
                cv2.error,
                pymupdf.FileDataError,
            ) as exc:
                result = dict(status="FAILED", error=type(exc).__name__)
                if isinstance(exc, ValueError) and str(exc) in {
                    "source_unavailable_or_hash_mismatch",
                    "source_changed",
                    "render_budget",
                    "pdf_byte_budget",
                    "invalid_page",
                    "frame_mismatch",
                    "layout_frame_mismatch",
                    "stale_layout_content",
                    "invalid_layout_words_or_budget",
                    "unverified_token_geometry",
                    "invalid_raster_or_budget",
                    "raster_frame_mismatch",
                }:
                    result["error"] = str(exc)
                logger.debug("Pagina %s | errore=%s", row["sample_id"], result["error"])
            status = result["status"]
            counts[
                "failed"
                if status == "FAILED"
                else "held"
                if status == "HOLD_LIMITATION"
                else "succeeded"
            ] += 1
            results.append(
                dict(
                    sample_id=row["sample_id"],
                    elapsed_ms=round(1000 * (monotonic() - page_start)),
                    **result,
                )
            )
            op.advance()
            logger.info(
                "%s | riuscite=%d hold=%d fallite=%d pendenti=%d",
                op.message(),
                counts["succeeded"],
                counts["held"],
                counts["failed"],
                len(rows) - op.done,
            )

        outcome = (
            "failed"
            if counts["failed"] == len(rows)
            else "partial"
            if counts["failed"] or counts["held"]
            else "success"
        )
        implementations = Path(__file__).parent
        report = dict(
            schema="nursind.missing_token_shadow.report.v1",
            policy=POLICY,
            manifest_digest=manifest_digest,
            implementation=code_digest(
                [
                    *implementations.glob("missing_token_*.py"),
                    implementations / "visual.py",
                    implementations / "inventory.py",
                    implementations / "contract.py",
                ]
            ),
            status=outcome,
            counts=dict(counts, reused_layouts=len(rows) - counts["failed"]),
            new_ocr_calls=0,
            remote_calls=0,
            records=results,
            elapsed_ms=round(1000 * (monotonic() - started)),
        )
        op.set_activity("pubblicazione report diagnostico")
        logger.info("OCR senza token shadow | pubblicazione di %d esiti", len(results))
        _publish(target, report)
        op.finish(status=outcome, details=f"{dict(counts)} | {target}")
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs", type=Path, default=Path("runs"))
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--verbose", action="store_true")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args(argv)
    setup_logging(args.verbose)
    cv2.setNumThreads(1)
    try:
        report = run(args.runs, args.manifest, args.out)
    except KeyboardInterrupt:
        return 130
    except (OSError, KeyError, TypeError, ValueError) as exc:
        logger.error("OCR senza token shadow | fallito | %s", type(exc).__name__)
        return 1
    if args.json:
        print(json.dumps(report, ensure_ascii=True))
    else:
        counts = report["counts"]
        print(
            f"{report['status']} | {counts['succeeded']} riuscite, {counts['held']} hold, "
            f"{counts['failed']} fallite | {args.out}"
        )
    return {"success": 0, "partial": 2, "failed": 1}[report["status"]]


if __name__ == "__main__":
    raise SystemExit(main())
