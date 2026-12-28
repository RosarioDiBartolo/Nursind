"""Reconcile persisted page evidence on a revision-pinned SQLite shadow."""
from collections import Counter, defaultdict
from hashlib import sha256
import json
import logging
import sqlite3
from pathlib import Path

from core.drive.io_json import write_json
from core.pipeline.progress import progress_operation
from core.semantic.delivery_gaps import failures
from core.workspace.canonical_page_state import POLICY, stored_page_state
from core.workspace.canonical_projection_materializer import project_state_row
from core.workspace.preactivation_delivery import legacy_delivery_state
from core.workspace.page_state_storage import archive_history, enabled, history_context, source_history

logger = logging.getLogger(__name__)


def event_identity(db):
    digest, counts = sha256(), Counter()
    cursor = db.execute("SELECT lot,ref,entity_id,payload FROM ready_projection ORDER BY lot,ref,entity_id")
    total = db.execute("SELECT count(*) FROM ready_projection").fetchone()[0]
    with progress_operation("Workspace | verifica identità timbrature", total=total) as progress:
        while rows := cursor.fetchmany(2048):
            for row in rows:
                digest.update(json.dumps(tuple(row), ensure_ascii=False).encode("utf-8"))
                digest.update(b"\n")
                counts[_block(row[0])] += 1
            progress.advance(len(rows))
    return dict(sha256=digest.hexdigest(), by_block=dict(counts))


def _block(lot):
    return lot.split("/", 1)[0]


def _ledger(db, ledger, revision):
    if ledger["schema"] != "nursind.delivery_review_history_scope.v1" or not (
        0 <= revision - ledger["revision"] <= 1
    ):
        raise ValueError("Historical inventory is outside the reconcilable revision")
    db.execute("""CREATE TABLE canonical_review_history(
        lot TEXT, ref TEXT, status TEXT, digest TEXT, page INTEGER, reasons TEXT,
        PRIMARY KEY(lot,ref)) WITHOUT ROWID""")
    db.executemany("INSERT INTO canonical_review_history VALUES(?,?,?,?,?,?)", (
        (r["lot"], r["ref"], r["eligibility"], r["source_digest"], r["original_page"],
         json.dumps(r["history_reasons"], ensure_ascii=False)) for r in ledger["records"]
    ))


def _migrate_lot(db, lot, root, stats, progress):
    import zlib

    history, archive = source_history(db, lot), archive_history(db, lot)
    failed = failures(Path(root))
    query = """SELECT e.ref,e.stage,e.payload,
        CASE WHEN e.stage='effective' AND (e.open_gaps>0
          OR json_array_length(e.payload,'$.residual_gaps')>0
          OR json_extract(e.payload,'$.delivery_gap')=1
          OR json_extract(e.payload,'$.state')='CLOSED_WITH_LIMITATIONS'
          OR json_type(e.payload,'$.manual_classification')='object')
          THEN (SELECT d.payload FROM detail_projection d WHERE d.lot=e.lot AND d.ref=e.ref)
        END
        FROM explorer_projection e WHERE e.lot=? AND (e.ref,e.stage)>(?,?)
        ORDER BY e.ref,e.stage LIMIT 128"""
    last_ref, last_stage = "", ""
    while batch := db.execute(query, (lot, last_ref, last_stage)).fetchall():
        last_ref, last_stage = batch[-1][:2]
        updates = []
        for ref, stage, payload, packed in batch:
            row = json.loads(payload)
            before = legacy_delivery_state(row, stage)
            detail = json.loads(zlib.decompress(packed)) if packed else None
            context = history_context(history, archive, row)
            entry = failed.get(row.get("source_file_id"))
            if entry and row.get("page") in entry["pages"]:
                row["projection_technical_failure"] = "extraction_error"
            row = project_state_row(row, stage, detail, published_delivery=before == "READY", **context)
            stored_page_state(row, stage)
            counters = stats[_block(lot)][stage]
            counters["before:" + before] += 1
            counters["functional_before:" + row["legacy_functional_state"]] += 1
            counters["after:" + row["page_state"]] += 1
            counters["transition:" + before + ">" + row["page_state"]] += 1
            counters["coverage:" + row["coverage_basis"]] += 1
            counters["history:" + row["history_scope"]] += 1
            for key, condition in (
                ("historical_delivery_signal", row.get("delivery_gap")),
                ("coverage_unknown_reason", row["page_state_reason"] == "coverage_unknown"),
                ("operational_queue", row["operational_queue_eligible"]),
                ("diagnostic_evidence_pages", any(g["disposition"] == "diagnostic" for g in row["gap_evidence"])),
                ("closure_discrepancies", row["selection_discrepancy"]),
            ):
                counters[key] += bool(condition)
            if row["selection_discrepancy"]:
                stats["closure_discrepancies"].append(dict(lot=lot, ref=ref, page=row["page"],
                    reason=row["selection_discrepancy"], evidence=row["gap_evidence"]))
            updates.append((json.dumps(row, ensure_ascii=False, separators=(",", ":")), lot, ref, stage))
        changed = db.executemany("UPDATE explorer_projection SET payload=? WHERE lot=? AND ref=? AND stage=?", updates)
        if changed.rowcount != len(updates):
            raise ValueError(f"Page identity changed during migration: {lot}")
        progress.advance(len(updates))


def reconcile_shadow(path, expected, ledger, report_path):
    path = Path(path).resolve(strict=True)
    if not path.name.endswith("-shadow.sqlite") or path.stat().st_nlink != 1:
        raise ValueError("Use a separate file named *-shadow.sqlite")
    with sqlite3.connect(path.as_uri() + "?mode=rw", uri=True) as db:
        with progress_operation(f"Workspace | riconciliazione shadow rev {expected}") as operation:
            db.execute("BEGIN IMMEDIATE")
            revision = db.execute("SELECT value FROM metadata WHERE key='revision'").fetchone()[0]
            if revision != expected:
                raise ValueError(f"Expected revision {expected}, found {revision}")
            if enabled(db):
                (saved,) = db.execute("SELECT value FROM metadata WHERE key='canonical_page_state_report'").fetchone()
                report = json.loads(saved)
                write_json(str(report_path), report)
                operation.finish(details=f"riuso=1 | report={report_path}")
                return report
            before = event_identity(db)
            _ledger(db, ledger, revision)
            totals = defaultdict(lambda: defaultdict(Counter))
            totals["closure_discrepancies"] = []
            total = db.execute("SELECT count(*) FROM explorer_projection").fetchone()[0]
            with progress_operation("Workspace | materializzazione stati pagina", total=total) as progress:
                for lot, root in db.execute("SELECT id,artifacts FROM lots ORDER BY id"):
                    _migrate_lot(db, lot, root, totals, progress)
            after = event_identity(db)
            if before != after:
                raise ValueError("READY projection identity changed")
            report = dict(revision=expected, policy=POLICY, rows=total, events=before,
                          blocks=totals, shadow=str(path))
            db.execute("INSERT INTO metadata VALUES('canonical_page_state',?)", (POLICY,))
            db.execute("INSERT INTO metadata VALUES('canonical_page_state_report',?)",
                       (json.dumps(report, ensure_ascii=False),))
            db.commit()
            write_json(str(report_path), report)
            operation.finish(details=f"righe={total} | shadow={path} | report={report_path}")
    return report
