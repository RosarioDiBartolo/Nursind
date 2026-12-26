"""One-to-one occurrence matching, with no weak match allowed to consume an anchored event."""

from collections import defaultdict
from datetime import date

from core.integration.revision_values import event_attributes
from core.pipeline.fingerprints import fingerprint
from core.punch_coverage.contract import Obligation, check_box
from core.semantic.models import event_pairing_status


def _intersects(a, b):
    return min(a[2], b[2]) > max(a[0], b[0]) and min(a[3], b[3]) > max(a[1], b[1])


def _anchor(item, anchor, revision):
    indices = anchor.get("word_indices") or ()
    boxes = anchor.get("boxes") or ()
    if not indices and not boxes:
        return "unknown"
    if anchor.get("layout_revision") != revision:
        return "stale"
    if indices and item["word_indices"] and not set(indices).intersection(item["word_indices"]):
        return "different"
    if boxes and item["bbox"] and not any(_intersects(item["bbox"], check_box(b)) for b in boxes):
        return "different"
    if indices and item["word_indices"] or boxes and item["bbox"]:
        return "same"
    return "unknown"


def _agrees(item, attrs):
    if item["direction"] and item["direction"] != attrs["direction"]:
        return False
    if item["date"] and item["date"] != attrs["date"]:
        return False
    if item["day"] and (not attrs["date"] or date.fromisoformat(attrs["date"]).day != item["day"]):
        return False
    return item["clock"] == attrs["time"]


def _assign(edges):
    """Maximum bipartite matching by augmenting paths. Duplicate values retain multiplicity."""
    owners = {}

    def visit(index, seen):
        for eid in edges[index]:
            if eid in seen:
                continue
            seen.add(eid)
            if eid not in owners or visit(owners[eid], seen):
                owners[eid] = index
                return True
        return False

    for index in sorted(edges, key=lambda i: len(edges[i])):
        visit(index, set())
    return {index: eid for eid, index in owners.items()}


def compare(identity, stage, evidence, entities):
    key = identity.record()["id"]
    events = {}
    incomplete = []
    for e in entities:
        if e["type"] != "event" or e.get("excluded"):
            continue
        eid = fingerprint([key, e["id"]])
        if eid in events or eid in incomplete:
            raise ValueError("duplicate_event_id")
        if event_pairing_status(e) != "READY":
            incomplete.append(eid)
        else:
            events[eid] = (event_attributes(e), e.get("anchor") or {})
    strong = defaultdict(list)
    weak = defaultdict(list)
    day_conflicts = defaultdict(list)
    conflicts = defaultdict(list)
    clocks = []
    for item in evidence:
        if item["kind"] != "clock":
            continue
        if item["role"] == "accounting":
            yield Obligation(key, stage, "accounting_hint", (item["id"],), "none", "EXCLUDED")
            continue
        index = len(clocks)
        clocks.append(item)
        for eid, (attrs, anchor) in events.items():
            if attrs["time"] != item["clock"]:
                continue
            location = _anchor(item, anchor, identity.layout_revision)
            if not _agrees(item, attrs):
                if location == "same":
                    if (
                        item["day"]
                        and attrs["date"]
                        and (not item["direction"] or item["direction"] == attrs["direction"])
                    ):
                        day_conflicts[index].append(eid)
                    else:
                        conflicts[index].append(eid)
            elif location == "same":
                strong[index].append(eid)
            elif location == "unknown":
                weak[index].append(eid)
            elif location == "stale":
                conflicts[index].append(eid)
    matched = _assign(strong)
    taken = set(matched.values())
    day_errors = _assign(
        {
            i: [e for e in choices if e not in taken]
            for i, choices in day_conflicts.items()
            if i not in matched
        }
    )
    taken.update(day_errors.values())
    possible = _assign(
        {
            i: [e for e in choices if e not in taken]
            for i, choices in weak.items()
            if i not in matched and i not in day_errors and not conflicts[i] and not strong[i]
        }
    )
    for i, item in enumerate(clocks):
        ref = (item["id"],)
        if i in matched:
            yield Obligation(
                key, stage, "anchored_occurrence", ref, "none", "MATCHED", (matched[i],)
            )
        elif i in day_errors:
            yield Obligation(
                key,
                stage,
                "anchored_day_conflict",
                ref,
                "check_row_date",
                "CONFLICTING",
                (day_errors[i],),
            )
        elif conflicts[i]:
            yield Obligation(
                key,
                stage,
                "identity_or_anchor_conflict",
                ref,
                "check_attributes",
                "CONFLICTING",
                tuple(conflicts[i]),
            )
        elif i in possible:
            yield Obligation(
                key,
                stage,
                "unverified_anchor",
                ref,
                "check_anchor",
                "INDETERMINATE",
                (possible[i],),
            )
        elif item["role"] in ("punch", "marker"):
            yield Obligation(key, stage, "unrepresented_occurrence", ref, "check_parse")
        else:
            yield Obligation(key, stage, "unknown_role", ref, "classify_role", "INDETERMINATE")
    unsupported = set(events) - taken - set(possible.values())
    for eid in sorted(unsupported):
        yield Obligation(
            key, stage, "event_without_layout_support", (), "check_event", "INDETERMINATE", (eid,)
        )
    for eid in incomplete:
        yield Obligation(
            key, stage, "incomplete_event", (), "check_attributes", "INDETERMINATE", (eid,)
        )
