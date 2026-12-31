"""Cross-check a prior local audit against current aliases, hashes and active reviews."""
from collections import Counter
from contextlib import ExitStack
import json
import zlib

from core.pipeline.completion import track_progress
from core.workspace import saved_coverage_io as io
from core.workspace.saved_coverage_audit import update_pairing
from core.workspace.historical_review_coverage import reconcile_complete_ai_review
from core.workspace.page_state_storage import approved_review_scope


def review_reason(db, ref, row, revision):
    sources = []
    sql = "SELECT id,kind,payload,active,origin FROM sources WHERE lot=? AND ref=?"
    for sid, kind, payload, active, origin in db.execute(sql, ref):
        sources.append(dict(id=sid, lot=ref[0], ref=ref[1], kind=kind, active=bool(active),
                            origin=origin, payload=json.loads(payload)))
    ai = [s for s in sources if s["kind"] == "ai" and s["active"]]
    if not ai:
        return "no_active_ai"
    if len(ai) != 1:
        return "multiple_active_ai"
    keys = db.execute(
        "SELECT d.composition_key,d.projection_key FROM pages p JOIN document_projection d "
        "ON p.lot=d.lot AND p.doc=d.doc WHERE p.lot=? AND p.ref=?", ref
    ).fetchone()
    _, raw = io.detail(db, ref)
    if not keys or not raw:
        return "missing_projection"
    receipt, seal = approved_review_scope(db, ai[0]["id"]) or (None, None)
    review = reconcile_complete_ai_review(
        *ref, row, json.loads(zlib.decompress(raw)), sources, keys, revision,
        receipt, {seal} if seal else set(), operational=True,
    )
    return review["review_evidence_reason"]


def refresh(runs, scope, archive, prior):
    pages, inventories = io.inventories(scope, archive)
    rows = list(io.records(prior / "pages.csv"))
    summary = json.loads((prior / "summary.json").read_bytes())
    if (len(rows) != len(pages) or {r["key"] for r in rows} != pages.keys()
            or Counter(r["reason"] for r in rows) != summary["reasons"]):
        raise ValueError("prior report does not match cohort")
    with ExitStack() as stack:
        db = io.readonly(stack, runs / ".workspace.sqlite")
        revision = db.execute("SELECT value FROM metadata WHERE key='revision'").fetchone()[0]
        refs = io.projection(db, pages)
        for item in track_progress(rows, total=len(rows), stage="Live detail and AI reconciliation"):
            key = item["key"]
            base, aliases = pages[key], refs[key]
            if any(item[a] != base[b] for a, b in (("lot", "lot"), ("baseline", "state"),
                                                   ("events", "events"), ("previous", "reason"))):
                raise ValueError("prior page mismatch")
            item["prior_revision"] = summary["revision"]
            item["prior_reason"] = item["reason"]
            item["current_states"] = "|".join(sorted({r["page_state"] for _, r in aliases}))
            item["current_events"] = "|".join(sorted({str(r["events"]) for _, r in aliases}))
            item["ai_check"] = "|".join(sorted({review_reason(db, ref, row, revision)
                                                 for ref, row in aliases}))
            if len(aliases) != int(base["aliases"]) or not aliases:
                item["reason"] = "alias_changed"
            elif any(r["page_state"] != base["state"] or r["events"] != int(base["events"])
                     for _, r in aliases):
                item["reason"] = "projection_changed"
            elif item["reason"].startswith("bound_") or item["reason"] == "archived_V4":
                if len(aliases) != 1:
                    item["reason"] = "alias_changed"
                    continue
                ref, row = aliases[0]
                source = inventories[-1].get(ref)
                if (not source or source["key"] != key or io.detail(db, ref)[0] != source["detail"]
                        or row["manual_reviewed"] or row["residual_gaps"]):
                    item["reason"] = "detail_changed"
        update_pairing(db, refs, rows)
    return revision, rows
