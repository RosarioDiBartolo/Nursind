"""Physical-page evidence for saved-only comparisons. Never grants clearance."""
from collections import defaultdict

from core.pipeline.fingerprints import fingerprint
from core.workspace.attendance_reconciliation import reconcile


def bind_unchanged_calendar(events, layout, probe):
    """Reusing a parse for an unedited arm still requires binding its day proof."""
    if probe["edits"]:
        raise ValueError("edited_layout_not_reusable")
    revision = fingerprint(layout)
    words = {w["word_index"]: w for w in layout["words"]}
    bound = []
    for event in events:
        line = event["line_id"]
        row = probe["rows"].get(line, {})
        if event["source_id"] != revision or event["original_source"] != revision:
            raise ValueError("unbound_reading")
        for token in event["tokens"]:
            word = words.get(token["index"])
            if not word or word["line_id"] != line or word["text"] != token["raw"]:
                raise ValueError("unbound_clock_token")
        day = words.get(row.get("index"), {})
        valid = row.get("inferred") == event["literal"][0] and day.get("line_id") == line
        bound.append(dict(event, date_bound=bool(valid), day_witness=row))
    return bound


def link_row(page, event):
    """Keep local coordinates and negative searches even for a resolved date."""
    source = event.get("original_source") or event["source_id"]
    if source != page["identity"]["layout_revision"]:
        raise ValueError("unbound_reading")
    indices = {t["index"] for t in event["tokens"]}
    rows = [r for r in page["hypotheses"]["rows"]
            if r["line_id"] == event["line_id"] and indices and indices <= set(r["word_indices"])]
    if len(rows) != 1:
        raise ValueError("unbound_row")
    row, = rows
    searches = [s for s in page["searches"] if s["search_id"] in row["search_ids"]]
    if len(searches) != len(row["search_ids"]) or any(
        s["physical_row_id"] != row["physical_row_id"] for s in searches
    ):
        raise ValueError("unbound_search")
    cells = [s for s in searches if s["cell"] and indices.intersection(s["cell"]["word_indices"])]
    return dict(reading=page["signature"], row=row["physical_row_id"],
                bound=row["date_bound"] and row["resolved_date"] == event["literal"][0],
                searches=row["search_ids"], cells=[s["search_id"] for s in cells],
                gaps=row["reference_ids"], fragments=row["fragment_ids"])


def _tokens(event):
    parent = event.get("original_source") or event.get("source_id")
    return {(parent, t["index"]) for t in event["tokens"]} if parent else set()


def compare_readings(scope, before, readings, *, rejected=(), blocked=None):
    """One already scoped physical page. Slots must be independently aligned.

    Equal values without a common slot are literal evidence only. A copy of
    a reading cannot provide independent support. Preserve the full A multiset.
    """
    excluded = {e["id"] for e in rejected}
    banned = set().union(*map(_tokens, rejected))
    groups = defaultdict(dict)
    positions = defaultdict(set)
    for existing in before:
        for token in _tokens(existing):
            positions[token].add(tuple(existing["literal"]))
        if existing.get("aligned_slot"):
            positions[("slot", existing["literal"][0], existing["aligned_slot"])].add(
                tuple(existing["literal"]))
    for events in readings.values():
        for event in events:
            tokens = _tokens(event)
            if event["id"] in excluded or tokens & banned:
                raise ValueError("rejected_occurrence_in_candidate")
            literal = tuple(event["literal"])
            slot = event.get("aligned_slot")
            if slot:
                positions[("slot", literal[0], slot)].add(literal)
            for token in tokens:
                positions[token].add(literal)
            groups[literal][fingerprint(event)] = event

    conflicts = set().union(*(v for v in positions.values() if len(v) > 1))
    candidates = []
    reasons = {}
    witnesses = {}
    for literal, group in sorted(groups.items()):
        items = [group[k] for k in sorted(group)]
        slots = {e.get("aligned_slot") for e in items}
        sources = defaultdict(set)
        for event in items:
            sources[event.get("original_source") or event["source_id"]].add(frozenset(_tokens(event)))
        reason = None
        if literal in conflicts:
            reason = "source_conflict"
        elif any(len(anchors) > 1 for anchors in sources.values()) or len(slots - {None}) > 1:
            reason = "documentary_duplicate_event"
        elif len(sources) > 1 and not all(slots):
            reason = "unverified_alignment"
        elif any(not _tokens(e) or not e.get("date_bound") or e.get("uncertainty") for e in items):
            reason = "insufficient_evidence"
        representative = items[0]
        key = representative["id"]
        if key in witnesses:
            raise ValueError("inconsistent_event_id")
        witnesses[key] = sorted(group)
        reasons[key] = reason or blocked
        candidates.append(representative)

    decisions = reconcile(scope, "joint", before, candidates, rejected=rejected)
    additions = []
    by_id = {e["id"]: e for e in candidates}
    for decision in decisions:
        key = decision["after_id"]
        if key not in witnesses:
            continue
        decision["reading_witnesses"] = witnesses[key]
        decision["hold_reason"] = reasons[key]
        if decision["reason_code"] == "addition_proposed":
            if reasons[key]:
                decision["reason_code"] = reasons[key]
            else:
                additions.append(by_id[key])
        decision["decision_id"] = fingerprint([scope, decision])
    return decisions, additions
