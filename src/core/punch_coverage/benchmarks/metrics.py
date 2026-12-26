"""M5 scoring isolated from detector; unknown data are not negatives or successes."""

from collections import Counter
from datetime import date
import math
import re

from core.punch_coverage.contract import FRAME, check_box

LABELS = {
    "complete_readable",
    "nonattendance_confirmed",
    "partial_unreadable",
    "uncertain",
    "physical_limitation",
}


def event_key(event):
    day, clock, direction = (event[k] for k in ("date", "time", "direction"))
    if (
        not isinstance(day, str)
        or date.fromisoformat(day).isoformat() != day
        or not isinstance(clock, str)
        or not re.fullmatch(r"(?:[01][0-9]|2[0-3]):[0-5][0-9]|24:00", clock)
        or direction not in ("E", "U")
    ):
        raise ValueError("invalid_verified_event")
    return day, clock, direction


def ratio(n, d):
    return n / d if d else None


def score_case(gold, prediction):
    """Strict date/time/direction multiset; boundary markers explicitly annotated, not auto ignored."""
    for key in ("sample_id", "source_digest", "layout_revision"):
        if gold[key] != prediction[key]:
            raise ValueError("stale_case")
    status = gold["label_status"]
    if status not in LABELS:
        raise ValueError("unknown_label_status")
    expected = Counter(event_key(e) for e in gold["events"])
    markers = Counter(event_key(e) for e in gold.get("printed_midnight_markers", []))
    if status == "nonattendance_confirmed" and expected:
        raise ValueError("contradictory_nonattendance")
    if status in ("complete_readable", "nonattendance_confirmed") and gold.get(
        "unreadable_regions"
    ):
        raise ValueError("contradictory_readability")
    if any(k[1] not in ("00:00", "24:00") for k in markers):
        raise ValueError("invalid_boundary_marker")
    actual = Counter(event_key(e) for e in prediction["events"])
    matches = sum((expected & actual).values())
    missing = sum((expected - actual).values())
    extras = actual - expected
    marker_matches = sum((extras & markers).values())
    potential_extra = sum((extras - markers).values())
    complete = status in ("complete_readable", "nonattendance_confirmed")
    confirmed_extra = potential_extra if complete else 0
    defect = True if missing or confirmed_extra else False if complete else None
    ready = prediction["functional_state"] == "READY"
    signal = prediction.get("coverage_state", "NOT_RUN")
    if signal not in ("SUSPECT", "INDETERMINATE", "SUPPORTED", "NOT_RUN"):
        raise ValueError("unknown_coverage_state")
    if status == "physical_limitation" and prediction.get("recovery_state") not in (
        None,
        "HOLD_LIMITATION",
    ):
        limitation_violation = True
    else:
        limitation_violation = False
    return dict(
        sample_id=gold["sample_id"],
        label_status=status,
        expected=sum(expected.values()),
        matched=matches,
        missing=missing,
        confirmed_extra=confirmed_extra,
        unadjudicated_extra=potential_extra - confirmed_extra,
        markers_represented=marker_matches,
        complete_reference=complete,
        precision=ratio(matches, matches + confirmed_extra) if complete else None,
        known_readable_recall=ratio(matches, sum(expected.values())),
        defect=defect,
        operational_ready=ready,
        false_ready=ready and defect is True,
        ready_unadjudicated=ready and defect is None,
        coverage_state=signal,
        hold=prediction.get("recovery_state"),
        limitation_violation=limitation_violation,
    )


def aggregate(cases):
    labeled = [p for p in cases if p["defect"] is not None]
    positives = [p for p in labeled if p["defect"]]
    negatives = [p for p in labeled if not p["defect"]]
    ready = [p for p in cases if p["operational_ready"]]
    comparable = [p for p in cases if p["complete_reference"]]
    total = Counter()
    for p in cases:
        total.update(
            {
                k: p[k]
                for k in (
                    "expected",
                    "matched",
                    "missing",
                    "confirmed_extra",
                    "unadjudicated_extra",
                    "markers_represented",
                )
            }
        )
    tp = sum(p["matched"] for p in comparable)
    fp = sum(p["confirmed_extra"] for p in comparable)
    suspect = sum(p["coverage_state"] == "SUSPECT" for p in positives)
    false_alarm = sum(p["coverage_state"] == "SUSPECT" for p in negatives)
    return dict(
        pages=len(cases),
        positive_pages=len(positives),
        negative_pages=len(negatives),
        unadjudicated_pages=len(cases) - len(labeled),
        complete_reference_pages=len(comparable),
        events=dict(total),
        known_readable_recall=ratio(total["matched"], total["expected"]),
        precision_complete_refs_only=ratio(tp, tp + fp),
        suspect_positive=suspect,
        suspect_sensitivity=ratio(suspect, len(positives)),
        suspect_negative=false_alarm,
        suspect_rate_negative=ratio(false_alarm, len(negatives)),
        positive_indeterminate=sum(p["coverage_state"] == "INDETERMINATE" for p in positives),
        abstentions=sum(p["coverage_state"] in ("INDETERMINATE", "NOT_RUN") for p in cases),
        holds=dict(Counter(p["hold"] for p in cases if p["hold"])),
        false_ready=sum(p["false_ready"] for p in ready),
        ready_pages=len(ready),
        ready_unadjudicated=sum(p["ready_unadjudicated"] for p in ready),
        limitation_violations=sum(p["limitation_violation"] for p in cases),
    )


def box_overlap(a, b):
    a, b = check_box(a), check_box(b)
    intersection = max(0, min(a[2], b[2]) - max(a[0], b[0])) * max(
        0, min(a[3], b[3]) - max(a[1], b[1])
    )
    aa = (a[2] - a[0]) * (a[3] - a[1])
    bb = (b[2] - b[0]) * (b[3] - b[1])
    center = ((a[0] + a[2]) / 2, (a[1] + a[3]) / 2)
    return (
        intersection / (aa + bb - intersection),
        intersection / aa,
        b[0] <= center[0] <= b[2] and b[1] <= center[1] <= b[3],
    )


def localization(golds, candidates, *, criterion="strict"):
    """One-to-one maximum matching: a wide region cannot take credit for many tokens."""
    if criterion not in ("strict", "center_covered"):
        raise ValueError("unknown_localization_criterion")
    for x in [*golds, *candidates]:
        if x["coordinate_space"] != FRAME:
            raise ValueError("coordinate_frame_mismatch")
        check_box(x["bbox"])
    edges = {}
    for i, g in enumerate(golds):
        edges[i] = []
        for j, c in enumerate(candidates):
            if any(g[k] != c[k] for k in ("source_digest", "layout_revision", "page_key")):
                continue
            iou, covered, center = box_overlap(g["bbox"], c["bbox"])
            if iou >= 0.5 if criterion == "strict" else covered >= 0.5 and center:
                edges[i].append(j)
    owners = {}

    def visit(i, seen):
        for j in edges[i]:
            if j in seen:
                continue
            seen.add(j)
            if j not in owners or visit(owners[j], seen):
                owners[j] = i
                return True
        return False

    for i in sorted(edges, key=lambda i: (len(edges[i]), i)):
        visit(i, set())
    return dict(
        criterion=criterion,
        localized=len(owners),
        gold=len(golds),
        candidates=len(candidates),
        unmatched_candidates=len(candidates) - len(owners),
        pairs=sorted((i, j) for j, i in owners.items()),
    )


def zero_error_bound(n, confidence=0.95):
    """One-sided binomial bound, only under independent probability sampling assumptions."""
    return 1 - math.exp(math.log1p(-confidence) / n) if n > 0 else None
