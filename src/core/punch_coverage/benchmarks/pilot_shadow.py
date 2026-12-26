"""Freeze M1 evidence on the 16-page pilot before any annotations are read. No OCR."""

import argparse
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import zlib

from core.documents.pdf_sources import PDFSources
from core.pipeline.fingerprints import fingerprint, code_digest
from core.punch_coverage.audit import _publish
from core.punch_coverage.contract import POLICY
from core.punch_coverage.snapshot import _identity
from core.punch_coverage.validation import validate
from core.punch_coverage.visual import render
from core.punch_coverage.benchmarks.holdout import SCHEMA


def sealed_input(path):
    value = json.loads(path.read_bytes())
    if value.get("id") != fingerprint({k: v for k, v in value.items() if k != "id"}):
        raise ValueError("invalid_seal")
    return value


def load_stages(db, row, prior):
    args = row["lot"], row["ref"]
    raw = db.execute("SELECT payload FROM pages WHERE lot=? AND ref=?", args).fetchone()
    if raw is None:
        raise ValueError("missing_snapshot_page")
    page = json.loads(raw[0])
    if fingerprint(page) != row["parsed_payload_digest"]:
        raise ValueError("stale_parsed_snapshot")
    identity = _identity(page, row)
    layout = page["integration_context"]["spatial_context"]
    if fingerprint(layout) != identity.layout_revision:
        raise ValueError("stale_layout_content")
    page["entities"] = [
        json.loads(r[0])
        for r in db.execute(
            "SELECT payload FROM parsed_entities WHERE lot=? AND ref=? ORDER BY ordinal", args
        )
    ]
    effective = json.loads(
        zlib.decompress(
            db.execute(
                "SELECT payload FROM detail_projection WHERE lot=? AND ref=?", args
            ).fetchone()[0]
        )
    )["page"]
    if _identity(effective, row) != identity:
        raise ValueError("stale_effective_snapshot")
    stages = dict(parsed=page, effective=effective)
    for name, p in stages.items():
        if (
            fingerprint(p["entities"]) != prior["stages"][name]["entity_digest"]
            or p["quality"]["functional_state"] != prior["stages"][name]["functional_state"]
        ):
            raise ValueError("prediction_snapshot_mismatch")
    return identity, layout, stages


def run(snapshot, runs, manifest, predictions):
    if (
        manifest["schema"] != SCHEMA
        or predictions["manifest_id"] != manifest["id"]
        or predictions["revision"] != manifest["revision"]
    ):
        raise ValueError("prediction_manifest_mismatch")
    by_id = {x["sample_id"]: x for x in predictions["records"]}
    pilot = [r for r in manifest["records"] if r["split"] == "pilot"]
    if len(pilot) != 16 or len(by_id) != len(predictions["records"]):
        raise ValueError("invalid_pilot_scope")
    records = []
    uri = snapshot.resolve().as_uri() + "?mode=ro&immutable=1"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        if db.execute("SELECT value FROM metadata WHERE key='revision'").fetchone() != (
            manifest["revision"],
        ):
            raise ValueError("stale_snapshot_revision")
        for row in pilot:
            try:
                identity, layout, stages = load_stages(db, row, by_id[row["sample_id"]])
                source = PDFSources(runs / "sources").resolve(identity.source_digest)
                if source is None:
                    raise ValueError("source_unavailable")
                gray, blank_verified, dpi = render(source, identity)
                data = validate(identity, layout, stages, gray, blank_verified=blank_verified)
                records.append(dict(sample_id=row["sample_id"], status="ok", dpi=dpi, **data))
            except (
                ValueError,
                TypeError,
                KeyError,
                OSError,
                RuntimeError,
                sqlite3.Error,
                zlib.error,
            ) as exc:
                # Explicit failure retained; no substitute pages and no silent exclusions.
                records.append(
                    dict(sample_id=row["sample_id"], status="failed", reason=type(exc).__name__)
                )
    value = dict(
        schema="nursind.punch_coverage.m5_pilot_shadow.v1",
        policy=POLICY,
        implementation=code_digest(Path(__file__).parent.parent.glob("*.py")),
        revision=manifest["revision"],
        manifest_id=manifest["id"],
        predictions_id=predictions["id"],
        records=records,
        new_ocr_calls=0,
        admitted_events=0,
    )
    return dict(id=fingerprint(value), **value)


def main(argv=None):
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--snapshot", type=Path, required=True)
    cli.add_argument("--runs", type=Path, default=Path("runs"))
    cli.add_argument("--manifest", type=Path, required=True)
    cli.add_argument("--predictions", type=Path, required=True)
    cli.add_argument("--out", type=Path, required=True)
    args = cli.parse_args(argv)
    root = (args.runs / "diagnostics").resolve()
    if (
        not args.snapshot.resolve().is_relative_to(root)
        or not args.out.resolve().is_relative_to(root)
        or args.out.exists()
    ):
        raise ValueError("require_frozen_backup_and_new_diagnostics")
    result = run(
        args.snapshot, args.runs, sealed_input(args.manifest), sealed_input(args.predictions)
    )
    _publish(args.out, result)
    print(
        json.dumps(
            dict(
                id=result["id"],
                pages=len(result["records"]),
                failed=sum(r["status"] == "failed" for r in result["records"]),
                new_ocr_calls=0,
            )
        )
    )


if __name__ == "__main__":
    main()
