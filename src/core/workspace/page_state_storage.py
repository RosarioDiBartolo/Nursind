"""Workspace activation and review exposure lookups for the page projection."""
import json

from core.workspace.canonical_page_state import POLICY, stored_page_state
from core.workspace.detached_history_scope import HistoryRecords, bound_targets, detached_snapshot


def enabled(db):
    row = db.execute("SELECT value FROM metadata WHERE key='canonical_page_state'").fetchone()
    return bool(row and row[0] == POLICY)


def source_history(db, lot, doc=None):
    records = HistoryRecords()
    scope, args = _scope("s", lot, doc)
    for ref, ident, kind in db.execute(
        f"SELECT s.ref,s.id,s.kind FROM sources s WHERE {scope} AND s.kind IN ('ai','review')", args
    ):
        records.setdefault(ref, []).append(dict(id=ident, source=kind))
    rows = detached_snapshot(db, lot)
    if rows:
        records.bound = bound_targets(db, lot, rows)
    for row in rows:
        ident, reason = row["id"], row["reason"]
        source = json.loads(row["payload"])
        if source.get("kind") in ("ai", "review"):
            # Without a verified binding, a detached record may refer to a page
            # whose reference changed. The lot-wide hold covers that ambiguity.
            records.setdefault(None, []).append(dict(id=ident, source="detached", reason=reason))
            if source.get("ref"):
                records.setdefault(source["ref"], []).append(
                    dict(id=ident, source="detached", reason=reason))
    return records


def history_context(records, archived, row):
    direct = records.get(row["ref"], [])
    archive = archived.get(row["ref"])
    scope = "detached_unknown" if records.get(None) else "unknown"
    evidence = list(direct)
    if archive:
        status, digest, page, provenance = archive
        if digest == row.get("source_sha256") and page == row.get("page"):
            evidence.append(dict(source="historical_inventory", status=status, reasons=provenance))
            if status == "REVIEWED":
                scope = "reviewed"
            elif (scope == "detached_unknown" and not direct
                  and status == "SCOPED_INVENTORY_NONINTERSECTION_ONLY"
                  and getattr(records, "bound", {}).get(row["ref"]) == (digest, page)):
                scope = "scoped_nonintersection"
            elif scope == "unknown":
                scope = {"HOLD_UNKNOWN": "archive_unknown",
                         "SCOPED_INVENTORY_NONINTERSECTION_ONLY": "scoped_nonintersection"}[status]
        else:
            scope = "archive_binding_changed"
    return dict(history_protected=bool(direct), history_scope=scope, review_evidence=evidence)


def archive_history(db, lot, doc=None):
    scope, args = _scope("a", lot, doc)
    return {ref: (status, digest, page, json.loads(reasons)) for ref, status, digest, page, reasons in
            db.execute(f"SELECT ref,status,digest,page,reasons FROM canonical_review_history a WHERE {scope}", args)}


def _scope(alias, lot, doc):
    if doc is None:
        return f"{alias}.lot=?", (lot,)
    return (f"{alias}.lot=? AND {alias}.ref IN (SELECT ref FROM pages WHERE lot=? AND doc=?)",
            (lot, lot, doc))


def require_recovery_eligible(db, lot, ref):
    if enabled(db):
        stored = db.execute("SELECT payload FROM explorer_projection "
                            "WHERE lot=? AND ref=? AND stage='effective'", (lot, ref)).fetchone()
        row = json.loads(stored[0]) if stored else {}
        stored_page_state(row, "effective")
        if not row["operational_queue_eligible"]:
            raise ValueError("Page recovery requires current review-history clearance")
