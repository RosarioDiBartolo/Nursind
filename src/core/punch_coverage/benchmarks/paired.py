"""Descriptive cross-tabulation of already scored M5 pages, without re-scoring."""

from collections import Counter

from core.punch_coverage.benchmarks.metrics import ratio


def _outcome(case):
    if case["defect"] is True:
        return "defect"
    if case["defect"] is False and case["complete_reference"]:
        return "exact"
    if case["defect"] is None and not case["complete_reference"]:
        return "unknown"
    raise ValueError("inconsistent_reference")


def paired_summary(pages):
    """Count one M1 signal per page. Physical restrictions are orthogonal to errors."""
    seen = set()
    transitions = Counter()
    signals = Counter()
    ready = Counter()
    required_holds = 0
    recorded_holds = 0
    for page in pages:
        key = page["sample_id"]
        if key in seen:
            raise ValueError("duplicate_sample_id")
        seen.add(key)
        parsed, effective = (page["stages"][stage] for stage in ("parsed", "effective"))
        signal = effective["coverage_state"]
        if signal not in ("SUSPECT", "INDETERMINATE", "NOT_RUN", "SUPPORTED"):
            raise ValueError("unknown_coverage_state")
        if (
            parsed["sample_id"] != key
            or effective["sample_id"] != key
            or parsed["coverage_state"] != signal
            or parsed["label_status"] != page["label_status"]
            or effective["label_status"] != page["label_status"]
            or parsed["expected"] != effective["expected"]
            or parsed["complete_reference"] != effective["complete_reference"]
            or effective["complete_reference"]
            != (page["label_status"] in ("complete_readable", "nonattendance_confirmed"))
            or page["physical_limit"] != (page["label_status"] == "physical_limitation")
        ):
            raise ValueError("unpaired_scores")
        before, after = _outcome(parsed), _outcome(effective)
        transitions[before, after, signal] += 1
        signals[after, signal] += 1
        if effective["operational_ready"]:
            ready[after, signal] += 1
        if page["physical_limit"]:
            required_holds += 1
            recorded_holds += effective["hold"] == "HOLD_LIMITATION"

    tp = signals["defect", "SUSPECT"]
    fp = signals["exact", "SUSPECT"]
    defects = sum(n for (outcome, _), n in signals.items() if outcome == "defect")
    return {
        "pages": len(seen),
        "transitions": [
            {"parsed": p, "effective": e, "signal": s, "count": n}
            for (p, e, s), n in sorted(transitions.items())
        ],
        "effective": {
            "suspect_precision_adjudicated": ratio(tp, tp + fp),
            "suspect_recall": ratio(tp, defects),
            "suspect_defect": tp,
            "suspect_exact": fp,
            "suspect_unknown": signals["unknown", "SUSPECT"],
            "suspect_exact_with_parsed_defect": transitions["defect", "exact", "SUSPECT"],
            "ready": ready.total(),
            "false_ready": sum(n for (outcome, _), n in ready.items() if outcome == "defect"),
            "false_ready_suspect": ready["defect", "SUSPECT"],
            "ready_unknown": sum(n for (outcome, _), n in ready.items() if outcome == "unknown"),
            "physical_hold_required": required_holds,
            "physical_hold_recorded": recorded_holds,
        },
    }
