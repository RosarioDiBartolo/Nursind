"""Evaluate a frozen annotation batch against pre-label predictions; never changes the model."""

import argparse
from collections import defaultdict, Counter
import json
from pathlib import Path

from core.documents.pdf_sources import PDFSources
from core.pipeline.fingerprints import fingerprint, file_digest
from core.punch_coverage.audit import _publish
from core.punch_coverage.benchmarks.metrics import score_case, aggregate
from core.punch_coverage.benchmarks.pilot_shadow import sealed_input

GOLD_SCHEMA = "nursind.punch_coverage.m5_gold.v1"


def normalize_gold(row, selected):
    if (
        row["source_digest"] != selected["source_digest"]
        or row["sample_id"] != selected["sample_id"]
    ):
        raise ValueError("gold_source_mismatch")
    if (
        str(row.get("page_no", selected["page_no"])) != str(selected["page_no"])
        or row.get("layout_revision", selected["layout_revision"]) != selected["layout_revision"]
        or row.get("rotation_ccw", selected.get("rotation_ccw")) != selected.get("rotation_ccw")
    ):
        raise ValueError("gold_page_mismatch")
    if type(row.get("complete")) is not bool or row["classification"] not in (
        "ATTENDANCE",
        "NON_ATTENDANCE",
        "UNCERTAIN",
    ):
        raise ValueError("invalid_gold_classification")
    physical = row.get("physical_limitation", False)
    if type(physical) is not bool:
        raise ValueError("invalid_limitation")
    if row["complete"] and (
        physical
        or row["classification"] == "UNCERTAIN"
        or row.get("unreadable")
        or row.get("unreadable_regions")
    ):
        raise ValueError("contradictory_gold_complete")
    status = (
        "physical_limitation"
        if physical
        else "nonattendance_confirmed"
        if row["classification"] == "NON_ATTENDANCE" and row["complete"]
        else "complete_readable"
        if row["complete"]
        else "uncertain"
        if row["classification"] == "UNCERTAIN"
        else "partial_unreadable"
    )
    if row["classification"] == "NON_ATTENDANCE" and row["events"]:
        raise ValueError("nonattendance_with_events")
    return dict(row, layout_revision=selected["layout_revision"], label_status=status)


def keyed(rows):
    result = {x["sample_id"]: x for x in rows}
    if len(result) != len(rows):
        raise ValueError("duplicate_sample_id")
    return result


def evaluate(
    runs, manifest, predictions, gold, *, split, shadow=None, gold_root=None, verify_source=True
):
    if (
        gold["schema"] != GOLD_SCHEMA
        or gold["manifest_id"] != manifest["id"]
        or gold["revision"] != manifest["revision"]
        or predictions["manifest_id"] != manifest["id"]
        or predictions["revision"] != manifest["revision"]
    ):
        raise ValueError("manifest_revision_mismatch")
    selected = keyed([r for r in manifest["records"] if r["split"] == split])
    labels = keyed(gold["records"])
    pred = keyed(predictions["records"])
    if not selected or set(labels) != set(selected) or set(pred) != set(keyed(manifest["records"])):
        raise ValueError("annotation_scope_mismatch")
    shadow_by = {}
    if shadow:
        if (
            shadow["manifest_id"] != manifest["id"]
            or shadow["predictions_id"] != predictions["id"]
            or shadow["revision"] != manifest["revision"]
            or shadow["admitted_events"] != 0
            or shadow["new_ocr_calls"] != 0
        ):
            raise ValueError("shadow_manifest_mismatch")
        shadow_by = keyed(shadow["records"])
        if set(shadow_by) != set(selected):
            raise ValueError("shadow_scope_mismatch")
    if gold.get("input_ledgers"):
        if gold_root is None:
            raise ValueError("missing_gold_ledger_root")
        for receipt in gold["input_ledgers"]:
            source = (gold_root / receipt["file"]).resolve()
            if (
                not source.is_relative_to(Path(runs).resolve() / "diagnostics")
                or file_digest(source) != receipt["sha256"]
            ):
                raise ValueError("gold_input_ledger_hash_mismatch")
    groups = defaultdict(list)
    pages = []
    raster_checks = Counter()
    for key, r in selected.items():
        label = normalize_gold(labels[key], r)
        p = pred[key]
        if (
            p["source_digest"] != r["source_digest"]
            or p["layout_revision"] != r["layout_revision"]
            or p["parser"] != r["parser"]
        ):
            raise ValueError("frozen_prediction_identity_mismatch")
        if verify_source and PDFSources(Path(runs) / "sources").resolve(r["source_digest"]) is None:
            raise ValueError("source_sha_mismatch")
        visual = label.get("raster_sha256") or label.get("visual_sha256")
        visual_path = (
            label.get("raster_file") or label.get("visual_file") or label.get("raster_path")
        )
        if visual_path:
            if gold_root is None or not visual:
                raise ValueError("missing_raster_proof")
            target = (gold_root / visual_path).resolve()
            root = Path(runs).resolve() / "diagnostics"
            if not target.is_relative_to(root) or file_digest(target) != visual:
                raise ValueError("raster_sha_mismatch")
            raster_checks["verified_file"] += 1
        elif visual:
            raster_checks["receipt_only_not_rehashed"] += 1
        else:
            raster_checks["no_raster_hash"] += 1
        d = shadow_by.get(key, {})
        signal = "NOT_RUN"
        structure = None
        if d.get("status") == "ok":
            if (
                d["identity"]["page_key"] != fingerprint([r["lot"], r["ref"]])
                or d["source_digest"] != r["source_digest"]
                or d["layout_revision"] != r["layout_revision"]
            ):
                raise ValueError("shadow_page_identity_mismatch")
            signal = d["coverage_status"]
            structure = d["structure"]["signal"]
        cases = {}
        for stage, values in p["stages"].items():
            result = score_case(
                label,
                dict(
                    values,
                    sample_id=key,
                    source_digest=r["source_digest"],
                    layout_revision=r["layout_revision"],
                    coverage_state=signal,
                ),
            )
            groups[(stage, "all")].append(result)
            groups[(stage, r["arm"])].append(result)
            groups[(stage, r["block"])].append(result)
            groups[(stage, r["method"])].append(result)
            groups[(stage, r["layout_family"])].append(result)
            cases[stage] = result
        pages.append(
            dict(
                sample_id=key,
                block=r["block"],
                arm=r["arm"],
                method=r["method"],
                layout_family=r["layout_family"],
                classification=label["classification"],
                label_status=label["label_status"],
                structure_signal=structure,
                shadow_status=d.get("status", "not_run"),
                physical_limit=label["label_status"] == "physical_limitation",
                stages=cases,
            )
        )
    summary = defaultdict(dict)
    for (stage, group), cases in groups.items():
        summary[stage][group] = aggregate(cases)
    value = dict(
        schema="nursind.punch_coverage.m5_evaluation.v1",
        manifest_id=manifest["id"],
        predictions_id=predictions["id"],
        gold_digest=fingerprint(gold),
        revision=manifest["revision"],
        split=split,
        shadow_id=shadow["id"] if shadow else None,
        pages=pages,
        counts=dict(Counter(p["label_status"] for p in pages)),
        raster_checks=dict(raster_checks),
        summary=dict(summary),
        recovery_scope="not run on new sample; physical limitations labeled, no inferred repair; M1 diagnostic status not extraction",
        limitations="Partial/uncertain labels contribute only explicitly readable events; unknown extra events are unadjudicated. No population extrapolation. Page SUSPECT is a diagnostic candidate, never new event.",
    )
    return dict(id=fingerprint(value), **value)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs", type=Path, default=Path("runs"))
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--predictions", type=Path, required=True)
    parser.add_argument("--gold", type=Path, required=True)
    parser.add_argument("--split", choices=["pilot", "confirmatory"], required=True)
    parser.add_argument("--shadow", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    if (
        not args.out.resolve().is_relative_to((args.runs / "diagnostics").resolve())
        or args.out.exists()
    ):
        raise ValueError("new_diagnostics_output_required")
    result = evaluate(
        args.runs,
        sealed_input(args.manifest),
        sealed_input(args.predictions),
        json.loads(args.gold.read_bytes()),
        split=args.split,
        shadow=sealed_input(args.shadow) if args.shadow else None,
        gold_root=args.gold.parent,
    )
    _publish(args.out, result)
    print(
        json.dumps(
            dict(
                id=result["id"],
                labels=result["counts"],
                raster_checks=result["raster_checks"],
                summary={k: v["all"] for k, v in result["summary"].items()},
            )
        )
    )


if __name__ == "__main__":
    main()
