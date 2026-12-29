"""Read Explorer's canonical queue and retain every logical alias of a physical page."""

from collections import Counter, defaultdict
import json
import re

from core.pipeline.fingerprints import fingerprint
from core.workspace.canonical_page_state import POLICY, STATES, stored_page_state


def _alias(lot, doc, row):
    stored_page_state(row, "effective")
    gaps = row["gap_evidence"]
    open_ids = {g["id"] for g in gaps if g.get("status") in ("OPEN", "CONFLICTING")}
    diagnostic = Counter(
        g["reason"] for g in gaps if g.get("id") in open_ids and g.get("disposition") == "diagnostic"
    )
    selected = set(row.get("selected_gap_ids") or ())
    return dict(
        lot=lot,
        document=fingerprint([lot, doc]),
        ref=fingerprint([lot, row["ref"]]),
        reason=row["page_state_reason"],
        history=row["history_scope"],
        protected=row["diagnostic_only"] or row["review_history_present"],
        eligible=row["operational_queue_eligible"],
        events=row["events"],
        delivery=row["delivery_counts"],
        selected=sorted(selected),
        selected_not_open=sorted(selected - open_ids),
        diagnostic=diagnostic,
        operational=Counter(
            g["reason"]
            for g in gaps
            if g.get("id") in open_ids and g.get("disposition") == "operational"
        ),
        projection=fingerprint(row),
    )


def inventory(db, previous):
    # A missing projection must not silently disappear from the denominator.
    counts = Counter()
    physical = defaultdict(list)
    targets = defaultdict(list)
    last = {(p["sha"], p["page"], a["ref"]) for p in previous for a in p["aliases"]}
    transitions = Counter()
    for lot, ref, doc, number, sha, state, policy in db.execute("""
        SELECT p.lot,p.ref,p.doc,p.number,json_extract(d.payload,'$.source_digest'),
               json_extract(e.payload,'$.page_state'),json_extract(e.payload,'$.page_state_policy')
        FROM pages p LEFT JOIN documents d ON d.lot=p.lot AND d.id=p.doc
        LEFT JOIN explorer_projection e ON e.lot=p.lot AND e.ref=p.ref AND e.stage='effective'
        ORDER BY p.lot,p.doc,p.number,p.ref"""):
        if state not in STATES or policy != POLICY:
            raise ValueError("invalid_effective_inventory")
        counts[lot] += 1
        if last:
            identity = sha, number, fingerprint([lot, ref])
            if identity in last:
                transitions[state] += 1
                last.remove(identity)
        physical[sha, number].append((lot, ref, state))
        if state == "REVIEW_REQUIRED":
            if not re.fullmatch("[0-9a-f]{64}", sha or "") or type(number) is not int or number < 1:
                raise ValueError("invalid_pdf_identity")
            targets[sha, number].append((lot, doc, ref))
    pages = []
    for (sha, number), refs in targets.items():
        aliases = []
        for lot, doc, ref in refs:
            row = json.loads(
                db.execute(
                    "SELECT payload FROM explorer_projection WHERE lot=? AND ref=? AND stage='effective'",
                    (lot, ref),
                ).fetchone()[0]
            )
            if (row["ref"], row["source_sha256"], row["page"]) != (ref, sha, number):
                raise ValueError("physical_reference_mismatch")
            aliases.append(_alias(lot, doc, row))
        other = Counter(s for _, _, s in physical[sha, number] if s != "REVIEW_REQUIRED")
        hold = (
            "protected"
            if any(a["protected"] for a in aliases)
            else "different_alias_state"
            if other
            else None
        )
        pages.append(
            dict(
                sha=sha,
                page=number,
                aliases=aliases,
                other_states=other,
                hold=hold,
                eligible=not hold and all(a["eligible"] for a in aliases),
                _row=row if len(refs) == 1 else None,
                _refs=[(l, r) for l, _, r in refs],
            )
        )
    transitions["missing_or_changed"] = len(last)
    return counts, pages, transitions
