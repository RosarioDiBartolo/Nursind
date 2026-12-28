"""Reconcile a sealed geometry generation with the canonical Effective projection."""
from contextlib import closing
import json
import logging
from pathlib import Path
import sqlite3
import zlib

from core.drive.io_json import write_json
from core.pipeline.progress import progress_operation
from core.workspace import expected_punch_gaps as geometry
from core.workspace.canonical_page_state import (
    apply_geometry_review, geometry_review_candidate, stored_page_state,
)
from core.workspace.canonical_projection_materializer import publication_binding
from core.workspace.geometry_cache_refresh import _validate_cache
from core.workspace.page_state_migration import event_identity
from core.workspace.page_state_storage import enabled

logger = logging.getLogger(__name__)


def _bound_ids(db, lot, ref, row, count, revision):
    packed = db.execute("SELECT payload FROM detail_projection WHERE lot=? AND ref=?",
                        (lot, ref)).fetchone()
    if not packed:
        raise ValueError("Missing Effective detail")
    detail = json.loads(zlib.decompress(packed[0]))
    page = detail["page"]
    binding = publication_binding(row, detail)
    if (not binding or row.get("ref") != ref or page["page_ref"] != ref
            or row.get("published_delivery_binding", binding) != binding):
        raise ValueError("Geometry publication binding changed")
    status, gaps = geometry.page_gaps(db, lot, page, revision)
    ids = []
    for gap in gaps:
        proof = gap["geometry_evidence"]
        if (gap["page_ref"] != ref or gap["type"] != "suspected_punch_region"
                or gap["status"] != "OPEN" or proof["schema"] != geometry.SCHEMA
                or proof["source_digest"] != binding[0] or proof["layout_revision"] != binding[2]
                or proof["disposition"]["covered"]):
            raise ValueError("Invalid open geometry evidence")
        ids.append(gap["gap_id"])
    if status != "current" or not ids or len(ids) != count or len(set(ids)) != count:
        raise ValueError("Stale or incomplete page geometry")
    return binding, ids


def _reconcile(db, revision):
    candidates = db.execute("SELECT lot,ref,count FROM geometry_gaps.candidate_pages ORDER BY lot,ref").fetchall()
    changes = []
    protected = other = reused = regions = events = 0
    with progress_operation("Workspace | verifica lacune geometriche", total=len(candidates)) as progress:
        progress.set_activity("lettura stati Effective e verifica identità di pagina")
        for lot, ref, count in candidates:
            found = db.execute("SELECT payload,ready FROM explorer_projection "
                               "WHERE lot=? AND ref=? AND stage='effective'", (lot, ref)).fetchone()
            if not found:
                raise ValueError("Missing Effective projection")
            row = json.loads(found[0])
            state = stored_page_state(row, "effective")
            if row["page_state_reason"] == "geometry_gap" or geometry_review_candidate(row):
                binding, ids = _bound_ids(db, lot, ref, row, count, revision)
                if state == "READY":
                    if row["published_delivery"]:
                        row["published_delivery_binding"] = binding
                    updated = apply_geometry_review(row, ids)
                    stored_page_state(updated, "effective")
                    changes.append((json.dumps(updated, ensure_ascii=False, separators=(",", ":")), lot, ref))
                elif row["geometry_gap_ids"] != ids:
                    raise ValueError("Geometry scope changed")
                else:
                    reused += 1
                regions += len(ids)
                events += found[1]
            elif state == "READY" and row["review_history_present"]:
                protected += 1
            else:
                other += 1
            progress.advance()
    with progress_operation("Workspace | aggiornamento stati sulla copia", total=len(changes)) as progress:
        for start in range(0, len(changes), 128):
            batch = changes[start:start + 128]
            written = db.executemany("UPDATE explorer_projection SET payload=? "
                                     "WHERE lot=? AND ref=? AND stage='effective'", batch)
            if written.rowcount != len(batch):
                raise ValueError("Effective projection changed")
            progress.advance(len(batch))
    return dict(candidates=len(candidates), changed=len(changes), reused=reused, protected_ready=protected,
                other=other, geometry_gaps=regions, ready_events_on_selected_pages=events)


def reconcile_geometry_shadow(path, expected, identity, report_path):
    path = Path(path).resolve(strict=True)
    if not path.name.endswith("-shadow.sqlite") or path.stat().st_nlink != 1:
        raise ValueError("Use a separate file named *-shadow.sqlite")
    with progress_operation(f"Workspace | stato geometrico shadow rev {expected}") as op:
        op.set_activity("attesa SQLite e verifica generazione geometrica")
        with closing(sqlite3.connect(path.as_uri() + "?mode=rw", uri=True)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            if not enabled(db) or geometry.snapshot_revision(db) != expected:
                raise ValueError("Canonical Workspace at expected revision required")
            if geometry.attach(db, expected) != "current" or geometry.generation(db) != identity:
                raise ValueError("Current sealed geometry snapshot required")
            meta = dict(db.execute("SELECT key,value FROM geometry_gaps.metadata"))
            verified = _validate_cache(geometry.cache_path(path), meta["visual_sha"] or None,
                                       expected_revision=expected)
            if verified != meta or int(meta["scanned"]) != db.execute("SELECT count(*) FROM detail_projection").fetchone()[0]:
                raise ValueError("Geometry census does not match Workspace")
            events = event_identity(db)
            counts = _reconcile(db, expected)
            if events != event_identity(db):
                raise ValueError("READY event identities changed")
            report = dict(revision=expected, geometry_identity=identity, rows=counts["changed"],
                          events=events, **counts)
            op.set_activity("commit SQLite sulla copia")
        op.set_activity("pubblicazione report")
        write_json(str(report_path), report)
        op.finish(details=f"aggiornate={counts['changed']} | riusate={counts['reused']} | "
                  f"protette={counts['protected_ready']} | altre={counts['other']} | "
                  f"errori=0 | pendenti=0 | copia={path} | report={report_path}")
    return report
