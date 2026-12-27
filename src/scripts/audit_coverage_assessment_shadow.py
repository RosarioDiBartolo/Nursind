"""Read-only final coverage assessment census; only after heavy writers finish."""

import argparse
from collections import Counter
from contextlib import closing, ExitStack
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import zlib

from core.workspace.coverage_assessment_shadow import stream_assessments


def _approved(path, expected_sha):
    if path is None:
        return set()
    raw = path.read_bytes()
    if sha256(raw).hexdigest() != expected_sha:
        raise ValueError("approved_manifest_digest_mismatch")
    value = json.loads(raw)
    if value.get("schema") != "nursind.approved_coverage_receipts.v1":
        raise ValueError("approved_manifest_schema_mismatch")
    checksums = value["receipt_digests"]
    if (
        not isinstance(checksums, list)
        or any(
            not isinstance(s, str) or len(s) != 64 or any(c not in "0123456789abcdef" for c in s)
            for s in checksums
        )
        or len(set(checksums)) != len(checksums)
    ):
        raise ValueError("invalid_approved_receipt_digests")
    return set(checksums)


def census(workspace, expected_revision, receipts_path=None, approved_path=None, approved_sha=None):
    if bool(receipts_path) != bool(approved_path) or bool(approved_path) != bool(approved_sha):
        raise ValueError("receipt_inventory_and_approved_manifest_required_together")
    approved = _approved(approved_path, approved_sha)
    totals, examples, details = Counter(), {}, Counter()
    with ExitStack() as stack:
        db = stack.enter_context(
            closing(
                sqlite3.connect(
                    Path(workspace).resolve().as_uri() + "?mode=ro", uri=True, timeout=5
                )
            )
        )
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        if db.execute("SELECT value FROM metadata WHERE key='schema'").fetchone() != (
            1,
        ) or db.execute("SELECT value FROM metadata WHERE key='revision'").fetchone() != (
            expected_revision,
        ):
            raise ValueError("workspace_schema_or_revision_mismatch")
        raw = db.execute("""SELECT lot,ref,payload FROM explorer_projection
                           WHERE stage='effective' AND (lot LIKE 'Blocco 1/%' OR lot LIKE 'Blocco 2-input/%')
                           ORDER BY lot,ref""")
        rows = ((lot, ref, json.loads(payload)) for lot, ref, payload in raw)
        receipts = (
            (json.loads(line) for line in stack.enter_context(receipts_path.open(encoding="utf-8")))
            if receipts_path
            else ()
        )

        def load_context(lot, ref):
            # Indexed point lookups only for attestation rows, not every page.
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
                    "SELECT id,kind,active,payload FROM sources WHERE lot=? AND ref=? AND active=1 AND kind='review'",
                    (lot, ref),
                )
            ]
            return page, hit[1], hit[2], expected_revision, sources

        for lot, ref, result, status in stream_assessments(
            rows, receipts, load_context, approved, details
        ):
            block = lot.split("/", 1)[0]
            totals[block] += 1
            key = (
                block,
                status["comparison"]["legacy_functional"] or "missing",
                status["comparison"]["legacy_delivery"],
                status["state"],
                status["reason"],
                status["coverage_basis"],
                result["coverage_reason"],
                str(status["diagnostic_only"]).lower(),
            )
            examples.setdefault(
                key, sha256(f"{expected_revision}:{lot}:{ref}".encode()).hexdigest()[:16]
            )
            totals[key] += 1
    if not all(totals[b] > 0 for b in ("Blocco 1", "Blocco 2-input")):
        raise ValueError("both_blocks_required")
    return {
        "schema": "nursind.coverage_assessment_shadow_census.v1",
        "workspace_revision": expected_revision,
        "approved_manifest_sha256": approved_sha,
        "approved_receipts": len(approved),
        "page_totals": {b: totals[b] for b in ("Blocco 1", "Blocco 2-input")},
        "dimensions": [
            "block",
            "old_functional",
            "old_delivery",
            "state",
            "state_reason",
            "coverage_basis",
            "coverage_reason",
            "diagnostic_only",
        ],
        "transitions": [
            {"dimensions": list(k), "pages": totals[k], "example_hash": examples[k]}
            for k in sorted(examples)
        ],
        "publication": "AUDIT_ONLY",
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace", type=Path, required=True)
    parser.add_argument("--revision", type=int, required=True)
    parser.add_argument(
        "--receipts",
        type=Path,
        help="sorted JSONL whole-page receipts from approved independent validation",
    )
    parser.add_argument("--approved-manifest", type=Path)
    parser.add_argument("--approved-sha256")
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    if args.out.exists():
        raise FileExistsError(args.out)
    result = census(
        args.workspace, args.revision, args.receipts, args.approved_manifest, args.approved_sha256
    )
    with args.out.open("x", encoding="utf-8") as file:
        json.dump(result, file, ensure_ascii=False, indent=2)
        file.write("\n")


if __name__ == "__main__":
    main()
