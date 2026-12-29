"""Measure only visually labelled clock/direction cases, never page coverage."""

from collections import Counter

from core.pipeline.fingerprints import fingerprint


def score(pages, reference):
    if reference["schema"] != "nursind.clock_labels.v1":
        raise ValueError("invalid_reference")
    current = {(p["sha"], p["page"], p["input"]): p["shadow"] for p in pages if "shadow" in p}
    seen = set()
    counts = {rule: Counter() for rule in ("baseline", "strict_box", "candidate")}
    skipped = Counter()
    for entry in reference["labels"]:
        key = entry["sha"], entry["page"], entry["input"]
        case = key, entry["gap"], entry["event"]
        verdict = entry["verdict"]
        if case in seen or verdict not in {"match", "conflict", "unknown"}:
            raise ValueError("invalid_or_duplicate_label")
        seen.add(case)
        if key not in current or verdict == "unknown":
            skipped["unknown" if verdict == "unknown" else "stale_or_held"] += 1
            continue
        hits = [m for m in current[key]["matches"] if (m["gap"], m["event"]) == case[1:]]
        for rule, values in counts.items():
            detected = bool(hits and (rule == "candidate" or hits[0][rule]))
            values[
                ("tp" if detected else "fn") if verdict == "match" else ("fp" if detected else "tn")
            ] += 1
    metrics = {}
    for rule, c in counts.items():
        found = c["tp"] + c["fp"]
        positive = c["tp"] + c["fn"]
        metrics[rule] = dict(
            tp=c["tp"],
            tn=c["tn"],
            fp=c["fp"],
            fn=c["fn"],
            precision=c["tp"] / found if found else None,
            recall=c["tp"] / positive if positive else None,
        )
    return dict(labels=len(seen), digest=fingerprint(reference), skipped=skipped, metrics=metrics)
