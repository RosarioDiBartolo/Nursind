"""M3 diagnostic coordinator entry point, paused/resumed with immutable journal. No live OCR."""

import argparse
import json
from pathlib import Path
import logging

from core.documents.pdf_sources import PDFSources
from core.pipeline.fingerprints import fingerprint, file_digest, code_digest
from core.punch_coverage.snapshot import snapshot
from core.punch_coverage.audit import _output, _publish
from core.punch_coverage.recovery_contract import Budget, Limitation
from core.punch_coverage.coordinator import PageInput, RunBudget, run_pages
from core.drive.logging_utils import setup_logging

logger = logging.getLogger(__name__)


def _diagnostic_root(runs, work):
    root = (runs / "diagnostics").resolve()
    target = work.resolve()
    if root != runs.resolve() / "diagnostics" or not target.is_relative_to(root) or target == root:
        raise ValueError("workdir_must_be_diagnostics_subdirectory")
    return target


def load_limitations(runs, path, revision):
    if not path:
        return {}
    raw = json.loads(path.read_bytes())
    if raw["revision"] != revision:
        raise ValueError("stale_limitations")
    limits = {}
    root = (runs / "diagnostics").resolve()
    for entry in raw["records"]:
        proof = (path.parent / entry["proof_file"]).resolve()
        obj = Limitation(**{k: v for k, v in entry.items() if k != "proof_file"})
        if (
            not proof.is_relative_to(root)
            or not proof.is_file()
            or file_digest(proof) != obj.proof_digest
        ):
            raise ValueError("unverified_limitation_proof")
        if obj.identity_id in limits:
            raise ValueError("duplicate_limitation")
        limits[obj.identity_id] = obj
    return limits


def main(argv=None):
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--runs", type=Path, default=Path("runs"))
    cli.add_argument("--sample", required=True, type=Path)
    cli.add_argument("--baseline", required=True, type=Path)
    cli.add_argument("--workdir", required=True, type=Path)
    cli.add_argument("--out", type=Path, help="Optional new JSON in runs/diagnostics")
    cli.add_argument("--resume", action="store_true", help="Resume the exact inputs and policy")
    cli.add_argument(
        "--step-limit",
        type=int,
        help="Pause after N attempts this invocation; not part of run identity",
    )
    cli.add_argument("--limitation-manifest", type=Path)
    cli.add_argument("--cell-checkpoint", action="append", default=[], type=Path)
    cli.add_argument("--page-attempts", type=int, default=8)
    cli.add_argument("--page-roi-cells", type=int, default=4)
    cli.add_argument("--page-roi-pixels", type=int, default=600000)
    cli.add_argument("--page-elapsed-ms", type=int, default=60000)
    cli.add_argument("--max-attempts", type=int, default=128)
    cli.add_argument(
        "--max-live-roi-cells", type=int, default=0, help="Always zero actual live OCR in this CLI"
    )
    cli.add_argument("--max-live-pixels", type=int, default=0)
    cli.add_argument("--max-elapsed-ms", type=int, default=120000)
    cli.add_argument("--max-rounds-per-page", type=int, default=8)
    cli.add_argument("--max-no-progress", type=int, default=3)
    cli.add_argument("--retry-geometry-failures", type=int, default=1)
    cli.add_argument("--verbose", "-v", action="store_true")
    args = cli.parse_args(argv)
    setup_logging(args.verbose)
    try:
        work = _diagnostic_root(args.runs, args.workdir)
        out = _output(args.runs, args.out) if args.out else None
        sample = json.loads(args.sample.read_bytes())
        baseline = json.loads(args.baseline.read_bytes())
        if baseline["revision"] != sample["revision"] or baseline.get("policy") != "shadow.1.1":
            raise ValueError("stale_baseline")
        if not 1 <= len(baseline["records"]) <= 64:
            raise ValueError("bounded_selection")
        by_key = {fingerprint([x["lot"], x["ref"]]): x for x in sample["records"]}
        if len(by_key) != len(sample["records"]):
            raise ValueError("duplicate_sample_identity")
        limits = load_limitations(args.runs, args.limitation_manifest, baseline["revision"])
        pages = []
        failures = []
        for record in baseline["records"]:
            if record["status"] == "failed":
                failures.append(dict(index=record["index"], reason="baseline_failed"))
                continue
            key = record["identity"]["page_key"]
            try:
                selection = dict(by_key[key])
                selection.setdefault("layout_revision", None)
                identity, layout, stages = snapshot(args.runs, baseline["revision"], selection)
                # Workspace revision pins the snapshot; independently compare the event
                # multiset digest and row count used in the frozen baseline.
                if set(stages) != set(record["metrics"]):
                    raise ValueError("stale_stage_set")
                for name, stage in stages.items():
                    metric = record["metrics"][name]
                    if (
                        fingerprint([e for e in stage["entities"] if e["type"] == "event"])
                        != metric["events_digest"]
                        or sum(
                            e["type"] == "daily_row" and not e.get("excluded")
                            for e in stage["entities"]
                        )
                        != metric["recognized_rows"]
                        or stage.get("quality", {}).get("functional_state")
                        != metric["functional_state"]
                    ):
                        raise ValueError("stale_stage_evidence")
                source = PDFSources(args.runs / "sources").resolve(identity.source_digest)
                if source is None:
                    raise ValueError("source_unavailable")
                pages.append(
                    PageInput(identity, layout, record, source, limits.get(identity.record()["id"]))
                )
            except (ValueError, TypeError, KeyError, OSError) as exc:
                failures.append(dict(index=record["index"], reason=type(exc).__name__))
        # A partial baseline/input does not silently drop permitted pages or become a smaller resume.
        if failures:
            if out:
                _publish(out, dict(status="INPUT_FAILED", failures=failures, admitted_events=0))
            print(dict(status="INPUT_FAILED", failures=failures))
            return 2
        provenance = dict(
            revision=baseline["revision"],
            baseline_digest=file_digest(args.baseline),
            m1_implementation=baseline["implementation"],
            coordinator_cli_implementation=code_digest([Path(__file__)]),
            sample_digest=file_digest(args.sample),
            limitation_manifest_digest=file_digest(args.limitation_manifest)
            if args.limitation_manifest
            else None,
        )
        page_budget = Budget(
            args.page_attempts, args.page_roi_cells, args.page_roi_pixels, args.page_elapsed_ms
        )
        run_budget = RunBudget(
            args.max_attempts,
            args.max_live_roi_cells,
            args.max_live_pixels,
            args.max_elapsed_ms,
            args.max_rounds_per_page,
            args.max_no_progress,
            args.retry_geometry_failures,
        )
        result = run_pages(
            pages,
            work,
            page_budget=page_budget,
            run_budget=run_budget,
            allow_reread=False,
            resume=args.resume,
            step_limit=args.step_limit,
            provenance=provenance,
            import_checkpoints=args.cell_checkpoint,
        )
        if out:
            _publish(out, result)
        print(
            dict(
                run_id=result["run_id"],
                diagnostic_status=result["diagnostic_status"],
                counts=result["counts"],
                costs=result["costs"],
                admitted_events=0,
            )
        )
        return 0
    except (ValueError, KeyError, TypeError, OSError, RuntimeError) as exc:
        # Keep local paths and raw OCR material out of ordinary logs.
        logger.error(
            "Coordinator shadow stopped: %s (%s)",
            type(exc).__name__,
            exc if isinstance(exc, ValueError) else "check diagnostics",
        )
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
