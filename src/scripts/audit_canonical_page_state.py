"""Read-only canonical migration staging census on frozen snapshot, never live."""

import argparse
from collections import Counter
from contextlib import ExitStack, closing
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import zlib

from core.workspace.canonical_page_state import materialize_page_state
from core.workspace.coverage_assessment_shadow import stream_assessments
from scripts.audit_coverage_assessment_shadow import _approved


def census(snapshot, revision, receipt_path=None, approved_path=None, approved_sha=None):
    snapshot = Path(snapshot).resolve()
    if snapshot == Path("runs/.workspace.sqlite").resolve():
        raise ValueError("use_frozen_snapshot_not_live_workspace")
    if bool(receipt_path) != bool(approved_path) or bool(approved_path) != bool(approved_sha):
        raise ValueError("approved_receipt_manifest_required")
    approved = _approved(approved_path, approved_sha)
    results, examples, totals, event_totals = Counter(), {}, Counter(), Counter()
    with ExitStack() as stack:
        db = stack.enter_context(
            closing(sqlite3.connect(snapshot.as_uri() + "?mode=ro", uri=True, timeout=5))
        )
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        if db.execute("SELECT value FROM metadata WHERE key='schema'").fetchone() != (
            1,
        ) or db.execute("SELECT value FROM metadata WHERE key='revision'").fetchone() != (
            revision,
        ):
            raise ValueError("snapshot_revision_mismatch")
        protected = {
            (lot, ref)
            for lot, ref in db.execute(
                """SELECT lot,ref FROM sources WHERE kind IN ('ai','review')
            UNION SELECT lot,json_extract(payload,'$.ref') FROM detached_sources
            WHERE json_extract(payload,'$.kind') IN ('ai','review')"""
            )
            if ref
        }
        # Detached records without exact ref cannot safely be assumed unreviewed.
        ambiguous_lots = {
            r[0]
            for r in db.execute(
                """SELECT DISTINCT lot FROM detached_sources WHERE json_extract(payload,'$.kind') IN ('ai','review')
            AND coalesce(json_extract(payload,'$.ref'),'')=''"""
            )
        }
        rows = db.execute("""SELECT lot,ref,payload,ready FROM explorer_projection
                           WHERE stage='effective' AND (lot LIKE 'Blocco 1/%' OR lot LIKE 'Blocco 2-input/%')
                           ORDER BY lot,ref""")
        current = {}

        def row_stream():
            for lot, ref, payload, ready in rows:
                row = json.loads(payload)
                if type(ready) is not int or row.get("events") != ready:
                    raise ValueError("ready_event_count_projection_mismatch")
                current.clear()
                current.update(row)
                yield lot, ref, row

        receipts = (
            (json.loads(line) for line in stack.enter_context(receipt_path.open(encoding="utf-8")))
            if receipt_path
            else ()
        )

        def load(lot, ref):
            hit = db.execute(
                """SELECT x.payload,d.composition_key,d.projection_key
                              FROM detail_projection x JOIN pages p USING(lot,ref)
                              JOIN document_projection d ON d.lot=p.lot AND d.doc=p.doc
                              WHERE x.lot=? AND x.ref=?""",
                (lot, ref),
            ).fetchone()
            if hit is None:
                raise ValueError("missing_detail_projection")
            page = json.loads(zlib.decompress(hit[0]))["page"]
            sources = [
                dict(
                    id=sid, lot=lot, ref=ref, kind=kind, active=active, payload=json.loads(payload)
                )
                for sid, kind, active, payload in db.execute(
                    "SELECT id,kind,active,payload FROM sources WHERE lot=? AND ref=? AND kind='review'",
                    (lot, ref),
                )
            ]
            return page, hit[1], hit[2], revision, sources

        for lot, ref, assessment, prior in stream_assessments(
            row_stream(), receipts, load, approved
        ):
            canonical = materialize_page_state(
                current,
                "effective",
                assessment,
                history_protected=(lot, ref) in protected or lot in ambiguous_lots,
            )
            block = lot.split("/", 1)[0]
            key = (
                block,
                prior["comparison"]["legacy_functional"] or "missing",
                prior["comparison"]["legacy_delivery"],
                canonical["page_state"],
                canonical["page_state_reason"],
                canonical["coverage_basis"],
                str(canonical["diagnostic_only"]).lower(),
                str(canonical["operational_queue_eligible"]).lower(),
            )
            results[key] += 1
            event_totals[key] += current["events"]
            totals[block] += 1
            examples.setdefault(key, sha256(f"{revision}:{lot}:{ref}".encode()).hexdigest()[:16])
    if not all(totals[b] for b in ("Blocco 1", "Blocco 2-input")):
        raise ValueError("both_blocks_required")
    impact = {}
    for b in totals:
        subset = [k for k in results if k[0] == b]
        impact[b] = {
            "pages": totals[b],
            "legacy_delivery_ready_pages": sum(results[k] for k in subset if k[2] == "READY"),
            "canonical_ready_pages": sum(results[k] for k in subset if k[3] == "READY"),
            "profile_ready_to_unknown_review_pages": sum(
                results[k]
                for k in subset
                if k[2] == "READY" and k[3] == "REVIEW_REQUIRED" and k[4] == "coverage_unknown"
            ),
            "coverage_basis_counts": {
                basis: sum(results[k] for k in subset if k[5] == basis)
                for basis in ("unknown", "user_attested", "independent_whole_page")
            },
            "page_state_counts": {
                state: sum(results[k] for k in subset if k[3] == state)
                for state in (
                    "READY",
                    "REVIEW_REQUIRED",
                    "BLOCKED",
                    "EXCLUDED",
                    "CLOSED_WITH_LIMITATIONS",
                )
            },
            "valid_events_by_page_state": {
                state: sum(event_totals[k] for k in subset if k[3] == state)
                for state in (
                    "READY",
                    "REVIEW_REQUIRED",
                    "BLOCKED",
                    "EXCLUDED",
                    "CLOSED_WITH_LIMITATIONS",
                )
            },
            "coverage_unknown_review_pages": sum(
                results[k] for k in subset if k[4] == "coverage_unknown"
            ),
            "protected_review_pages": sum(
                results[k] for k in subset if k[3] == "REVIEW_REQUIRED" and k[6] == "true"
            ),
            "concrete_queue_eligible_pages": sum(results[k] for k in subset if k[7] == "true"),
            "valid_event_export_unchanged": sum(event_totals[k] for k in subset),
            "valid_events_at_risk_if_nonready_pages_suppressed": sum(
                event_totals[k] for k in subset if k[3] != "READY"
            ),
        }
    return dict(
        schema="nursind.canonical_page_state_migration_audit.v1",
        revision=revision,
        publication="AUDIT_ONLY",
        approved_manifest_sha256=approved_sha,
        impact=impact,
        dimensions=[
            "block",
            "legacy_functional",
            "legacy_delivery",
            "page_state",
            "page_state_reason",
            "coverage_basis",
            "diagnostic_only",
            "operational_queue_eligible",
        ],
        transitions=[
            dict(
                dimensions=list(k),
                pages=results[k],
                valid_events=event_totals[k],
                example_hash=examples[k],
            )
            for k in sorted(results)
        ],
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot", type=Path, required=True)
    parser.add_argument("--revision", type=int, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--receipts", type=Path)
    parser.add_argument("--approved-manifest", type=Path)
    parser.add_argument("--approved-sha256")
    args = parser.parse_args()
    if args.out.exists():
        raise FileExistsError(args.out)
    result = census(
        args.snapshot, args.revision, args.receipts, args.approved_manifest, args.approved_sha256
    )
    with args.out.open("x", encoding="utf-8") as file:
        json.dump(result, file, ensure_ascii=False, indent=2)
        file.write("\n")


if __name__ == "__main__":
    main()
