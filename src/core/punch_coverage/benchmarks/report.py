"""M5 compact retrospective report from explicit frozen receipts; no new analysis or OCR."""

import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path

from core.pipeline.fingerprints import fingerprint, file_digest
from core.punch_coverage.audit import _publish
from core.punch_coverage.benchmarks.metrics import ratio, zero_error_bound


def report(root):
    m = root / "coverage-shadow-m1"
    a = root / "adaptive-coverage-20261226"
    provenance = {}

    def load(path):
        data = json.loads(path.read_bytes())
        provenance[path.relative_to(root).as_posix()] = file_digest(path)
        return data

    gold = load(a / "regression-gold-v1.json")
    reg = load(m / "regression-m11-lane-final.json")
    summary = load(m / "m11-benchmark-final-summary.json")
    for item in summary["reports"]:
        name = Path(item["path"].replace("\\", "/")).name
        if file_digest(m / name) != item["sha256"]:
            raise ValueError("m11_report_hash_mismatch")
    if reg["evaluation"]["reference_digest"] != fingerprint(gold):
        raise ValueError("regression_reference_mismatch")
    totals = gold["totals"]
    e = reg["evaluation"]
    reg_out = dict(
        split="development_regression_known",
        pages=totals["pages"],
        readable_expected_events=totals["events"],
        matched=totals["matched"],
        missing=totals["missing"],
        extra=totals["extra"],
        partially_unreadable_pages=totals["partially_unreadable"],
        known_event_recall=ratio(totals["matched"], totals["events"]),
        observed_precision_on_annotated_events=ratio(
            totals["matched"], totals["matched"] + totals["extra"]
        ),
        precision_scope="descriptive, one partially unreadable page prevents universal precision claim",
        defective_pages=e["pages_with_missing"],
        suspect_defective=e["flagged_with_missing"],
        suspect_without_known_omissions=e["flagged_without_known_missing"],
        other_pages=e["pages_compared"] - e["pages_with_missing"],
        lexical_localization=e["support"],
    )
    prior_gold = load(a / "holdout-gold-v1.json")
    prior = load(a / "holdout-baseline-comparison-v1.json")
    h = load(m / "holdout-m11-lane-final.json")
    if prior["gold_sha256"] != provenance["adaptive-coverage-20261226/holdout-gold-v1.json"]:
        raise ValueError("holdout_reference_mismatch")
    by_key = {fingerprint([x["lot"], x["ref"]]): x for x in prior["records"]}
    states = Counter()
    conflict_pages = []
    flagged_bad = 0
    bad = 0
    negative_suspect = 0
    bad_indeterminate = 0
    for r in h["records"]:
        baseline = by_key[r["identity"]["page_key"]]
        states[r["coverage_status"]] += 1
        has_issue = bool(
            baseline["confirmed_not_midnight_missing"] or baseline["confirmed_not_midnight_extra"]
        )
        bad += has_issue
        flagged_bad += has_issue and r["coverage_status"] == "SUSPECT"
        bad_indeterminate += has_issue and r["coverage_status"] == "INDETERMINATE"
        negative_suspect += not has_issue and r["coverage_status"] == "SUSPECT"
        if has_issue:
            conflict_pages.append(
                dict(
                    sample_id=baseline["sample_id"],
                    state=r["coverage_status"],
                    wrong_dates=r["metrics"]["effective"]["anchored_days"]["conflicting"],
                )
            )
    summed = Counter()
    for row in prior["blocks"].values():
        summed.update(row)
    hold = dict(
        split="former_holdout_now_development",
        pages=len(prior_gold["records"]),
        expected=summed["expected"],
        matched=summed["matched"],
        missing=summed["missing"],
        extra=summed["extra"],
        marker_matches=summed["markers_represented"],
        exact_readable_recall=ratio(summed["matched"], summed["expected"]),
        observed_precision_excluding_explicit_markers=ratio(
            summed["matched"], summed["matched"] + summed["extra"]
        ),
        false_ready_baseline_pages=bad,
        baseline_ready_pages=len(prior["records"]),
        suspect_defective=flagged_bad,
        indeterminate_defective=bad_indeterminate,
        suspect_other=negative_suspect,
        states=dict(states),
        wrong_date_pages=conflict_pages,
        by_block=prior["blocks"],
    )
    sample = load(m / "no-rows-m11-disjoint.json")
    n = load(m / "no-rows-m11-disjoint-lane-final.json")
    ledger = load(a / "no-rows-audit/verified-ledger.json")
    if (
        provenance["adaptive-coverage-20261226/no-rows-audit/verified-ledger.json"]
        != summary["ledger_sha256"]
    ):
        raise ValueError("ledger_mismatch")
    truth = {fingerprint([r["lot"], r["ref"]]): r for r in ledger["records"]}
    classes = defaultdict(Counter)
    opens = defaultdict(Counter)
    for r in n["records"]:
        label = truth[r["identity"]["page_key"]]["classification"]
        classes[label][r["structure"]["signal"]] += 1
        flag = any(
            o["reason"] == "timecard_without_rows" and o["status"] == "OPEN"
            for o in r["obligations"]
        )
        opens[label]["open" if flag else "not_open"] += 1
    if len(n["records"]) != len(sample["records"]):
        raise ValueError("no_row_sample_mismatch")
    norows = dict(
        split="disjoint_from_targeted_tuning_but_enriched_no_rows",
        pages=len(n["records"]),
        labels={k: dict(v) for k, v in classes.items()},
        timecard_without_rows_open={k: dict(v) for k, v in opens.items()},
        positive_timecard_signal=classes["ATTENDANCE"]["timecard_like"],
        actual_attendance=sum(classes["ATTENDANCE"].values()),
        nonattendance_timecard_signal=classes["NON_ATTENDANCE_CONFIRMED"]["timecard_like"],
        actual_nonattendance=sum(classes["NON_ATTENDANCE_CONFIRMED"].values()),
        uncertain_labels=sum(classes["UNCERTAIN"].values()),
        warning="No-row detection subgroup, not a population-wide false-positive rate; non-timecard signal is not proof of nonattendance.",
    )
    bbox_gold = load(a / "regression-missing-visual-bboxes-v1.json")
    bbox = load(a / "regression-missing-visual-bboxes-comparison-v1.json")
    m2 = load(m / "m2-regression-plan-v3.json")
    if (
        bbox["gold_sha256"]
        != provenance["adaptive-coverage-20261226/regression-missing-visual-bboxes-v1.json"]
        or m2["retrospective_crop_comparison"]["gold_digest"] != bbox["gold_sha256"]
        or m2["baseline_digest"] != provenance["coverage-shadow-m1/regression-m11-lane-final.json"]
    ):
        raise ValueError("localization_reference_mismatch")
    plan_counts = Counter(req["strategy"] for p in m2["plans"].values() for req in p["requests"])
    bbox_out = dict(
        gold=len(bbox_gold["records"]),
        detector_candidate_covered=sum(r["candidate_covered"] for r in bbox["records"]),
        detector_strict=sum(r["strict_localized"] for r in bbox["records"]),
        m2_at_cap_covered=m2["retrospective_crop_comparison"]["covered"],
        m2_at_cap_strict=m2["retrospective_crop_comparison"]["strict"],
        m2_plan_requests=dict(plan_counts),
        new_ocr_calls=m2["new_ocr_calls"],
        admitted_events=m2["admitted_events"],
        warning="Broad candidate band ≠ exact token localization; M2 0/11 at cap, not recovered; no new operational events.",
    )
    cells = load(m / "m2-historical-cell-pilot-v3.json")
    rotation = load(m / "m2-rotation-historical-v1.json")
    m3 = load(m / "m3-final-verification.json")
    m4 = load(m / "m4-final-verification.json")
    for row in m3:
        kind = row["sample"]
        paused = load(m / f"m3-{kind}-pause-vfinal.json")
        final = load(m / f"m3-{kind}-complete-vfinal.json")
        if (
            row["pause_sha256"] != provenance[f"coverage-shadow-m1/m3-{kind}-pause-vfinal.json"]
            or row["final_sha256"]
            != provenance[f"coverage-shadow-m1/m3-{kind}-complete-vfinal.json"]
            or paused["run_id"] != final["run_id"]
            or row["run_id"] != final["run_id"]
            or final["admitted_events"] != 0
        ):
            raise ValueError("m3_receipt_mismatch")
    result = dict(
        schema="nursind.punch_coverage.m5_retrospective.v1",
        revision=966,
        scope="historical_only_no_production_activation",
        regression=reg_out,
        former_holdout=hold,
        no_rows=norows,
        localization=bbox_out,
        recovery=dict(
            historical_cells=dict(
                imported=sum(x["imported"] for x in cells["checked"]),
                new_ocr_calls=cells["new_ocr_calls"],
                admitted_events=cells["admitted_events"],
            ),
            historical_rotation=rotation,
            m3=m3,
        ),
        m4=m4,
        statistical_limits=dict(
            zero_errors_in_20_upper_95_if_iid=zero_error_bound(20),
            zero_errors_in_120_upper_95_if_iid=zero_error_bound(120),
            minimum_zero_error_iid_n_for_upper_below_1pct=299,
            note="Illustrative only: samples nonrandom/stratified and some enriched; no binomial certification of these results.",
        ),
        provenance=provenance,
    )
    return dict(id=fingerprint(result), **result)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--diagnostics", type=Path, default=Path("runs/diagnostics"))
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    if not args.out.resolve().is_relative_to(args.diagnostics.resolve()) or args.out.exists():
        raise ValueError("new_diagnostic_output_required")
    result = report(args.diagnostics)
    _publish(args.out, result)
    print(
        json.dumps(
            dict(
                id=result["id"],
                regression=result["regression"],
                former_holdout=result["former_holdout"],
                no_rows=result["no_rows"],
                localization=result["localization"],
            ),
            ensure_ascii=True,
        )
    )


if __name__ == "__main__":
    main()
