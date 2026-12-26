"""M1 comparison produces proposals only. There is no writer to the domain model."""

from collections import Counter
from dataclasses import replace
from hashlib import sha256

from core.pipeline.fingerprints import fingerprint
from core.punch_coverage.contract import Obligation
from core.punch_coverage.inventory import inventory, normalized_words, punch_bands, in_band
from core.punch_coverage.matching import compare
from core.punch_coverage.visual import glyph_mask, visual_inventory
from core.punch_coverage.day_geometry import date_evidence
from core.punch_coverage.structure import structure, row_check


def _document_checks(key, evidence, blank_verified):
    # A single stray component or a word merely falling in a projected band is weak
    # evidence. Repeated unattached glyph groups must occur on distinct baselines.
    residuals = [
        e["bbox"]
        for e in evidence
        if e["kind"] == "unrepresented_ink" and e["role"] == "punch_zone"
    ]
    for item in evidence:
        kind = item["kind"]
        ref = (item["id"],)
        if kind in ("partial_ink", "unrepresented_ink"):
            box = item["bbox"]
            repeated = any(
                abs(box[0] - other[0]) < 0.02 and (box[3] < other[1] or other[3] < box[1])
                for other in residuals
            )
            status = (
                "OPEN"
                if (kind == "unrepresented_ink" and item["role"] == "punch_zone" and repeated)
                else "INDETERMINATE"
            )
            yield Obligation(key, "document_layout", kind, ref, "localize_region", status)
        elif kind == "white_raster":
            if blank_verified:
                yield Obligation(
                    key, "document_layout", "documented_blank", ref, "none", "EXCLUDED"
                )
            else:
                yield Obligation(
                    key,
                    "document_layout",
                    "unverified_blank",
                    ref,
                    "verify_source",
                    "INDETERMINATE",
                )
        elif kind in ("malformed_clock", "uncertain_text", "unclassified_in_band") or (
            item["confidence"] is not None and item["confidence"] < 65
        ):
            reason = "dubious_reading" if kind == "clock" else kind
            action = "check_crop" if item["bbox"] else "localize_region"
            status = (
                "OPEN"
                if (item["role"] in ("punch", "marker") and kind in ("malformed_clock", "clock"))
                else "INDETERMINATE"
            )
            yield Obligation(key, "document_layout", reason, ref, action, status)


def validate(identity, layout, stages, gray=None, *, blank_verified=False):
    identity_record = identity.record()
    key = identity_record["id"]
    words, invalid = normalized_words(layout, identity)
    bands = punch_bands(words)
    items, anchor_count = date_evidence(words, list(inventory(words, key, bands)), gray)
    evidence = [item.record() for item in items]
    mask = glyph_mask(gray) if gray is not None else None
    observed = structure(identity, words, items, anchor_count, gray, mask, blank_verified)
    by_id = {item["id"]: item for item in evidence}
    limits = []
    if gray is not None:
        for item in visual_inventory(gray, words, key, mask):
            if item.kind != "white_raster" and in_band(item.bbox, bands):
                item = replace(item, role="punch_zone")
            evidence.append(item.record())
    else:
        limits.append("raster_unavailable")
    if layout.get("words") is None:
        limits.append("layout_unavailable")
    elif not words:
        limits.append("no_tokens")
    if invalid:
        limits.append("invalid_word_boxes")
    if "effective" not in stages:
        limits.append("effective_unavailable")
    confirmed_blank = (
        blank_verified
        and not words
        and not any(
            e["type"] == "event" and not e.get("excluded")
            for p in stages.values()
            for e in p["entities"]
        )
    )
    obligations = [o.record() for o in _document_checks(key, evidence, confirmed_blank)]
    metrics = {}
    for stage, page in stages.items():
        checks = [o.record() for o in compare(identity, stage, evidence, page["entities"])]
        obligations.extend(checks)
        counts = Counter(c["reason"] for c in checks)
        represented = counts["anchored_occurrence"]
        missing = counts["unrepresented_occurrence"]
        day_errors = counts["anchored_day_conflict"]
        denominator = represented + missing + day_errors + counts["identity_or_anchor_conflict"]
        recognized_rows, row_issue = row_check(observed, page, stage)
        if row_issue:
            obligations.append(row_issue)
        day_supported = sum(
            c["reason"] == "anchored_occurrence" and by_id[c["evidence_ids"][0]]["day"] is not None
            for c in checks
        )
        metrics[stage] = dict(
            functional_state=page.get("quality", {}).get("functional_state"),
            events_digest=fingerprint([e for e in page["entities"] if e["type"] == "event"]),
            reasons=dict(counts),
            recognized_rows=recognized_rows,
            row_issue=row_issue["reason"] if row_issue else None,
            anchored_days=dict(
                consistent=day_supported,
                unknown=represented - day_supported,
                conflicting=day_errors,
            ),
            day_support_ratio=day_supported / (represented + day_errors)
            if represented + day_errors
            else None,
            observed_anchor_ratio=represented / denominator if denominator else None,
            evaluated_occurrences=denominator,
            uncertain=sum(o["status"] in ("INDETERMINATE", "CONFLICTING") for o in checks),
        )
    suspect = any(o["status"] in ("OPEN", "CONFLICTING") for o in obligations)
    return dict(
        identity=identity_record,
        structure=observed,
        source_digest=identity.source_digest,
        layout_revision=identity.layout_revision,
        scope="partial",
        coverage_status="SUSPECT" if suspect else "INDETERMINATE",
        limits=limits,
        layout_words=len(words),
        invalid_boxes=invalid,
        raster_digest=fingerprint([gray.shape, sha256(gray.tobytes()).hexdigest()])
        if gray is not None
        else None,
        metrics=metrics,
        evidence=evidence,
        obligations=obligations,
        attempts=[],
    )
