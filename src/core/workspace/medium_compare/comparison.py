"""Join page-local occurrences, preserving unmatched and repeated evidence."""

from collections import Counter

from core.pipeline.fingerprints import fingerprint
from core.semantic.gap_diagnostics import inferred

from .alignment import active_links, event_value, locate
from .replay import replay


def _identity(page):
    return tuple(page["page_record"].get("source_" + k) for k in ("employee", "employee_id"))


def _previous(source, key, ref, page):
    digest, n = key.split("-")
    if n == "1":
        return "start", None
    before = source.reference(f"{digest}-{int(n) - 1}", previous=True)
    if not before or before[1][0] != ref[0]:
        return "not_admissible", None
    previous, layout = source.historical(before[1])
    if not all(_identity(page)) or _identity(previous) != _identity(page):
        return "identity_unbound", None
    return "available", layout


def _balance(history, medium, ready):
    h, m, e = map(Counter, (history["events"], medium["events"], ready.values()))
    return {name: counts.total() for name, counts in {
        "historical": h, "medium": m, "ready": e, "historical_ready": h & e,
        "medium_ready": m & e, "both_ready": h & m & e, "either_ready": (h | m) & e,
        "medium_only_ready": (m & e) - h, "historical_only_ready": (h & e) - m,
        "unparsed_ready": e - (h | m), "extra_medium": m - e, "extra_historical": h - e,
    }.items()}


def _unique_cells(replay_result, ready):
    """Keep distinct event IDs separate even when equal values are repeated."""
    cells = replay_result["cells"]
    multiplicity = Counter(ready.values())
    parsed = Counter(replay_result["events"])
    refs = {value: ref for ref, (value, _, _) in cells.items()}
    return {i: refs[v] for i, v in ready.items() if multiplicity[v] == parsed[v] == 1 and v in refs}


def _bind(occurrences, ready, h, m, prefix=""):
    for label, result in (("historical", h), ("medium", m)):
        cells = _unique_cells(result, ready)
        for item in occurrences:
            item[prefix + label + "_cell"] = cells.get(item["id"])


def _locations(observations, ready, old, new):
    links = active_links(observations, ready)
    h, h_ambiguous = locate(observations, old)
    m, m_ambiguous = locate(observations, new)
    rows = []
    counts = Counter(observations=len(observations), linked=len(links))
    for i, observation in enumerate(observations):
        left, right = h.get(i, {}), m.get(i, {})
        counts["ambiguous_position"] += i in h_ambiguous or i in m_ambiguous
        if i in links:
            same_left, same_right = bool(left.get("same_time")), bool(right.get("same_time"))
            counts["historical_position"] += same_left
            counts["medium_position"] += same_right
            counts["position_gain"] += same_right and not same_left
            counts["position_loss"] += same_left and not same_right
            counts["historical_conflict"] += bool(left and not same_left)
            counts["medium_conflict"] += bool(right and not same_right)
            counts["direction_conflict"] += bool(left.get("direction_conflict") or right.get("direction_conflict"))
        rows.append(dict(
            observation=i + 1, observation_sha256=fingerprint(observation), event_id=links.get(i),
            historical=left or None, medium=right or None,
            historical_ambiguous=i in h_ambiguous, medium_ambiguous=i in m_ambiguous,
        ))
    return rows, counts, set(links.values())


def compare_one(source, key):
    slot = source.reference(key)
    if not slot:
        raise ValueError("outside_comparison_scope")
    row, ref, current = slot
    page, old = source.historical(ref)
    new, seal = source.receipt(row, old)
    ready, observations = source.active(ref)
    active = {e["id"]: e for e in page["entities"] if e["type"] == "event" and e["id"] in ready}
    if len(ready) != current["events"] or {i: event_value(e["value"]) for i, e in active.items()} != ready:
        raise ValueError("ready_projection_mismatch")
    positions, counts, linked = _locations(observations, ready, old, new)
    occurrences = []
    for i, value in ready.items():
        event = active[i]
        occurrences.append(dict(
            id=i, value=value, origin=event["provenance"]["origin"], inferred=bool(inferred(event)),
            historical_indices=(event.get("anchor") or {}).get("word_indices", []), linked=i in linked,
        ))
    counts["unlinked_ready"] = len(ready) - len(linked)
    counts["inferred_ready"] = sum(o["inferred"] for o in occurrences)
    counts["prior_study"] = int(row["prior_study"])
    h, m = replay(key, old), replay(key, new)
    _bind(occurrences, ready, h, m)
    counts.update(_balance(h, m, ready))
    state, previous = _previous(source, key, ref, page)
    continuity = dict(status=state)
    if previous:
        before = replay(key, old, previous, _identity(page))
        after = replay(key, new, previous, _identity(page))
        _bind(occurrences, ready, before, after, "adjacent_")
        continuity.update(historical=before, medium=after, previous_layout=fingerprint(previous))
        counts["available_previous"] += 1
        counts.update({"adjacent_" + k: v for k, v in _balance(before, after, ready).items()})
    return dict(
        summary=dict(counts), source_ref=fingerprint(ref), receipt_sha256=seal,
        historical=h, medium=m, continuity=continuity, observations=positions, ready=occurrences,
        prior_study=row["prior_study"], use="complementary_only",
    )
