"""Optional retrospective comparison, downstream of detection. No gold enters validation."""

from collections import Counter
from datetime import date

from core.pipeline.fingerprints import fingerprint


def _key(row):
    return fingerprint([row["lot"], row["ref"]])


def _score_page(record, reference):
    if (
        record["source_digest"] != reference["source_digest"]
        or record["layout_revision"] != reference["layout_revision"]
    ):
        raise ValueError("stale_reference")
    items = {e["id"]: e for e in record["evidence"]}
    occurrences = []
    ink = []
    for o in record["obligations"]:
        if o["status"] != "OPEN":
            continue
        if o["stage"] == "effective" and o["reason"] == "unrepresented_occurrence":
            item = items[o["evidence_ids"][0]]
            if item["bbox"]:
                occurrences.append(item)
        if o["stage"] == "document_layout" and o["reason"] == "unrepresented_ink":
            ink.append(o["evidence_ids"][0])
    # Prefer fully dated evidence, then printed day, then an undated location.
    occurrences.sort(key=lambda e: (not e["date"], not e["day"], e["id"]))
    missing = reference["baseline_missing"]
    expected = Counter((e["date"], e["time"], e["direction"]) for e in reference["expected"])
    if Counter(map(tuple, missing)) - expected:
        raise ValueError("invalid_baseline")
    findings = []
    for index, (full, clock, direction) in enumerate(missing):
        day = date.fromisoformat(full).day
        match = next(
            (
                e
                for e in occurrences
                if e["clock"] == clock
                and e["direction"] == direction
                and e["day"] in (None, day)
                and e["date"] in (None, full)
            ),
            None,
        )
        if match:
            occurrences.remove(match)
        findings.append(
            dict(
                reference_index=index,
                reference_clock=clock,
                reference_direction=direction,
                evidence_id=match["id"] if match else None,
                support=(
                    "date_clock_direction"
                    if match and match["date"]
                    else "day_clock_direction"
                    if match and match["day"]
                    else "clock_direction"
                    if match
                    else "unlocalized"
                ),
            )
        )
    return dict(
        index=record["index"],
        label_status=reference.get("label_status"),
        flagged=record["coverage_status"] == "SUSPECT",
        missing=findings,
        page_ink_hints=len(ink),
        other_candidate_clocks=len(occurrences),
    )


def evaluate(report, reference):
    if reference["revision"] != report["revision"]:
        raise ValueError("stale_reference_revision")
    by_key = {_key(r): r for r in reference["records"]}
    if len(by_key) != len(reference["records"]):
        raise ValueError("duplicate_reference")
    pages = []
    for r in report["records"]:
        if r["status"] == "failed":
            continue
        pages.append(_score_page(r, by_key[r["identity"]["page_key"]]))
    support = Counter(item["support"] for page in pages for item in page["missing"])
    return dict(
        scope="retrospective_only",
        reference_digest=fingerprint(reference),
        pages_compared=len(pages),
        pages_failed=len(report["records"]) - len(pages),
        pages_with_missing=sum(bool(p["missing"]) for p in pages),
        flagged_with_missing=sum(p["flagged"] and bool(p["missing"]) for p in pages),
        flagged_without_known_missing=sum(p["flagged"] and not p["missing"] for p in pages),
        missing=sum(support.values()),
        support=dict(support),
        pages=pages,
    )
