"""M2 diagnostic-only entry point: plan or replay existing layout/readings, never live OCR."""

import argparse
import json
from pathlib import Path

from core.pipeline.fingerprints import fingerprint, file_digest
from core.punch_coverage.audit import _output, _publish
from core.documents.pdf_sources import PDFSources
from core.punch_coverage.snapshot import snapshot
from core.punch_coverage.recovery import plan_page, execute_plan, AttemptCache
from core.punch_coverage.recovery_contract import Budget, Limitation, SCHEMA, POLICY
from core.punch_coverage.recovery_replay import (
    import_cell_checkpoint,
    replay_rotation_pilot,
    compare_crop_gold,
)


def main(argv=None):
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--runs", type=Path, default=Path("runs"))
    cli.add_argument("--sample", required=True, type=Path)
    cli.add_argument("--baseline", type=Path)
    cli.add_argument("--out", required=True, type=Path)
    cli.add_argument(
        "--layout-replay", action="store_true", help="Recompute frozen geometry, never call OCR"
    )
    cli.add_argument("--cell-checkpoint", action="append", default=[], type=Path)
    cli.add_argument("--rotation-pilot", type=Path)
    cli.add_argument("--gold-bboxes", type=Path)
    cli.add_argument(
        "--limitation-manifest",
        type=Path,
        help="Explicit source/layout-bound visual evidence, not inferred",
    )
    cli.add_argument("--max-attempts", type=int, default=8)
    cli.add_argument("--max-roi-cells", type=int, default=4)
    cli.add_argument("--max-roi-pixels", type=int, default=600000)
    cli.add_argument("--max-elapsed-ms", type=int, default=60000)
    args = cli.parse_args(argv)
    out = _output(args.runs, args.out)
    if args.rotation_pilot:
        result = replay_rotation_pilot(args.runs, args.sample, args.rotation_pilot)
        _publish(out, result)
        print(result["summary"])
        return 0
    if not args.baseline:
        cli.error("--baseline is required")
    if args.cell_checkpoint and not args.layout_replay:
        cli.error("--cell-checkpoint requires --layout-replay")
    sample = json.loads(args.sample.read_bytes())
    baseline = json.loads(args.baseline.read_bytes())
    if sample["revision"] != baseline["revision"] or baseline.get("policy") != "shadow.1.1":
        raise ValueError("stale_baseline")
    if not 1 <= len(baseline["records"]) <= 64:
        raise ValueError("bounded_selection")
    selected = {fingerprint([x["lot"], x["ref"]]): x for x in sample["records"]}
    budget = Budget(args.max_attempts, args.max_roi_cells, args.max_roi_pixels, args.max_elapsed_ms)
    limits = {}
    if args.limitation_manifest:
        manifest = json.loads(args.limitation_manifest.read_bytes())
        if manifest["revision"] != sample["revision"]:
            raise ValueError("stale_limitations")
        for entry in manifest["records"]:
            obj = Limitation(**{k: v for k, v in entry.items() if k != "proof_file"})
            root = (args.runs / "diagnostics").resolve()
            proof = (args.limitation_manifest.parent / entry["proof_file"]).resolve()
            if (
                not proof.is_relative_to(root)
                or not proof.is_file()
                or file_digest(proof) != obj.proof_digest
            ):
                raise ValueError("unverified_limitation_proof")
            if obj.identity_id in limits:
                raise ValueError("duplicate_limitation")
            limits[obj.identity_id] = obj
    cache = AttemptCache()
    plans = {}
    executions = []
    failures = []
    for record in baseline["records"]:
        if record["status"] == "failed":
            failures.append(dict(index=record["index"], reason="baseline_failed"))
            continue
        key = record["identity"]["page_key"]
        try:
            selection = dict(selected[key])
            selection.setdefault("layout_revision", None)
            identity, layout, _ = snapshot(args.runs, baseline["revision"], selection)
            plan = plan_page(
                record,
                identity,
                layout,
                budget=budget,
                limitation=limits.get(identity.record()["id"]),
            )
            plans[key] = plan.record()
            if args.layout_replay:
                path = PDFSources(args.runs / "sources").resolve(identity.source_digest)
                if path is None:
                    raise ValueError("source_unavailable")
                imports = []
                for checkpoint in args.cell_checkpoint:
                    for request in plan.requests:
                        if request.strategy == "REREAD_ROI":
                            imported = import_cell_checkpoint(request, layout, checkpoint, cache)
                            if imported:
                                imports.append(imported)
                executions.append(
                    dict(
                        index=record["index"],
                        imported_readings=imports,
                        **execute_plan(plan, record, layout, path, cache=cache),
                    )
                )
        except (ValueError, TypeError, KeyError, OSError, RuntimeError) as exc:
            failures.append(dict(index=record["index"], reason=type(exc).__name__))
    result = dict(
        schema=SCHEMA,
        policy=POLICY,
        mode="shadow",
        revision=baseline["revision"],
        baseline_digest=file_digest(args.baseline),
        selection_digest=file_digest(args.sample),
        plans=plans,
        executions=executions,
        failures=failures,
        admitted_events=0,
        new_ocr_calls=0,
    )
    if args.gold_bboxes:
        result["retrospective_crop_comparison"] = compare_crop_gold(
            plans, args.gold_bboxes, args.sample
        )
    _publish(out, result)
    print(
        dict(plans=len(plans), executions=len(executions), failures=len(failures), new_ocr_calls=0)
    )
    return 2 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
