"""Compare two signed-clock rules on identical, already stored evidence.

An agreement is a lead for visual review. It can never publish coverage.
"""

from collections import Counter, defaultdict

from core.documents.ocr_recovery_policy import explicit_clock
from core.semantic.anchors import item_box, normalize_box
from core.semantic.event_coverage import page_coverage
from core.semantic.models import event_pairing_status
from core.semantic.page_state import functional_state, operational, PENDING
from core.tools.structural_ocr_crops import area, overlap
from core.tools.structural_segmentation_metrics import iou
from core.workspace.analysis_region_links import accessory_clock
from core.workspace.documentary_additions import literal
from core.workspace.canonical_page_state import materialize_page_state
from core.workspace.page_state_evidence import selection_evidence


def _signed(word):
    raw = word["text"]
    base = explicit_clock(raw, exact=True)
    parsed = base or accessory_clock(raw)
    if not parsed or not parsed[3] or parsed[1:3] in ((0, 0), (24, 0)):
        return None
    return (f"{parsed[1]:02}:{parsed[2]:02}", parsed[0]), bool(base)


def _events(page):
    by_word = defaultdict(list)
    for event in page["entities"]:
        if event["type"] != "event" or event.get("excluded"):
            continue
        anchor = event.get("anchor") or {}
        if anchor.get("layout_revision") == page["geometry"]["layout_revision"]:
            for index in anchor.get("word_indices", []):
                by_word[index].append(event)
    return by_word


def _centred(box, other):
    return other[0] < (box[0] + box[2]) / 2 < other[2] and other[1] < (box[1] + box[3]) / 2 < other[3]


def _same_cell(a, b, score):
    # A tight glyph box can sit inside a much wider OCR rectangle. Keep
    # mutual centre containment, an area floor and the unique overlap test.
    return score >= 0.6 or (
        score >= 0.4
        and _centred(a, b)
        and _centred(b, a)
        and overlap(a, b) >= 0.9 * min(area(a), area(b))
    )


def _pairs(layout, original, effective, gaps):
    # The published word index belongs exclusively to the original frame.
    events = _events(effective)
    words = {w["word_index"]: w for w in original["words"]}
    boxes = [(w, normalize_box(item_box(w), layout)) for w in layout["words"]]
    if len(words) != len(original["words"]) or len({w["word_index"] for w, _ in boxes}) != len(boxes):
        raise ValueError("ambiguous_word_index")
    for gap in gaps:
        if (
            gap["type"] != "ocr_quality"
            or gap["status"] != "OPEN"
            or gap.get("depends_on")
            or gap["reason"] != "low_confidence_date_or_clock"
        ):
            continue
        anchor = gap["anchor"]
        indices = anchor.get("word_indices", [])
        if (
            anchor.get("layout_revision") != effective["geometry"]["layout_revision"]
            or len(indices) != 1
            or len(events[indices[0]]) != 1
        ):
            continue
        event = events[indices[0]][0]
        if (
            event_pairing_status(event) != "READY"
            or event["anchor"]["word_indices"] != indices
            or event["anchor"].get("boxes") != anchor.get("boxes")
        ):
            continue
        word = words[indices[0]]
        box = normalize_box(item_box(word), original)
        if not box or [list(box)] != anchor.get("boxes"):
            continue
        old = _signed(word)
        if not old or old[0] != literal(event)[1:]:
            continue
        # Reject split/merged readings and competing overlaps, even for equal times.
        matches = [(w, b, score) for w, b in boxes if b and (score := iou(box, b)) > 0.1]
        if len(matches) != 1:
            continue
        new, other, score = matches[0]
        fresh = _signed(new)
        if (
            not _same_cell(box, other, score)
            or not fresh
            or fresh[0] != old[0]
            or not 90 <= new["confidence"] <= 100
        ):
            continue
        yield dict(
            gap=gap["gap_id"],
            event=event["id"],
            original=word["word_index"],
            medium=new["word_index"],
            iou=round(score, 4),
            strict_box=score >= 0.6,
            baseline=score >= 0.6 and old[1] and fresh[1],
        )


def _trial(effective, ids):
    return dict(
        effective,
        gaps=[dict(g, status="COVERED") if g["gap_id"] in ids else g for g in effective["gaps"]],
    )


def _projection(effective, ids, row):
    # Do not transfer a prior delivery binding, geometry disposition or attestation
    # to an altered page. Only simulate the ordinary unreviewed, unknown-basis case.
    if (
        row["coverage_basis"] != "unknown"
        or row.get("published_delivery_binding")
        or row.get("geometry_gap_ids")
        or row["review_status"] != "not_reviewed"
    ):
        return "not_simulated"
    trial = _trial(effective, ids)
    detail = dict(page=trial, coverage=page_coverage(trial))
    selected, _ = selection_evidence(detail, set(), row, evidence_changed=True)
    proposed = dict(
        row,
        delivery_gap=bool(selected["counts"]),
        delivery_counts=selected["counts"],
        selected_gap_ids=selected["gap_ids"],
        legacy_functional_state=functional_state(trial),
        new_operational_gap_ids=selected["new_operational_gap_ids"],
    )
    fields = materialize_page_state(proposed, "effective", history_scope=row["history_scope"])
    return fields["page_state_reason"]


def compare(layout, original, effective, row=None):
    code_words = [w["word_index"] for w in layout["words"] if accessory_clock(w["text"])]
    gaps = [g for g in effective["gaps"] if g["status"] in PENDING and operational(g)]
    result = dict(code_words=code_words, open=len(gaps), matches=[], review_only=True)
    if layout is original:
        return dict(result, reason="single_reading")
    if (
        layout.get("rotation_ccw") not in (0, 90, 180, 270)
        or original.get("rotation_ccw", 0) != layout["rotation_ccw"]
        or any(abs(layout[k] - original[k]) > 0.001 for k in ("width", "height"))
    ):
        return dict(result, reason="different_frames")
    pairs = list(_pairs(layout, original, effective, gaps))
    multiplicity = Counter(p["medium"] for p in pairs)
    result["matches"] = [p for p in pairs if multiplicity[p["medium"]] == 1]
    # A sensitivity check of the semantic rule only. Preserve all original
    # gaps and never treat the hypothetical result as an Explorer transition.
    for rule in ("baseline", "strict_box", "candidate"):
        ids = {p["gap"] for p in result["matches"] if rule == "candidate" or p[rule]}
        if ids:
            result[rule] = functional_state(_trial(effective, ids))
            if rule == "candidate" and row is not None:
                result["hypothetical_reason"] = _projection(effective, ids, row)
    return result


def metrics(pages):
    by_group = defaultdict(Counter)
    for p in pages:
        if "shadow" not in p:
            continue
        group = by_group["sampled" if p["seen"] else "remaining"]
        s = p["shadow"]
        group.update(
            pages=1,
            codes=len(s["code_words"]),
            code_pages=int(bool(s["code_words"])),
            baseline=sum(x["baseline"] for x in s["matches"]),
            strict_box=sum(x["strict_box"] for x in s["matches"]),
            agreements=len(s["matches"]),
            pages_with_agreement=int(bool(s["matches"])),
            baseline_clear=int(s.get("baseline") == "READY"),
            strict_box_clear=int(s.get("strict_box") == "READY"),
            hypothetical_clear=int(s.get("candidate") == "READY"),
        )
        if "reason" in s:
            group[s["reason"]] += 1
        if "hypothetical_reason" in s:
            group["projected_" + s["hypothetical_reason"]] += 1
    return dict(by_group)
