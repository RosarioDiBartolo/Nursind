"""Single-pass read-only shadow census; run only after heavy writers finish."""

import argparse
import hashlib
import json
import sqlite3
from collections import Counter
from contextlib import closing
from pathlib import Path

from core.workspace.page_status_shadow import derive_page_status


def census(workspace, expected_revision):
    counts = Counter()
    examples = {}
    totals = Counter()
    with closing(
        sqlite3.connect(Path(workspace).resolve().as_uri() + "?mode=ro", uri=True, timeout=5)
    ) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        schema = db.execute("SELECT value FROM metadata WHERE key='schema'").fetchone()
        revision = db.execute("SELECT value FROM metadata WHERE key='revision'").fetchone()
        if schema != (1,) or revision != (expected_revision,):
            raise ValueError("Workspace schema/revision mismatch")
        rows = db.execute(
            """SELECT lot,ref,payload FROM explorer_projection
               WHERE stage='effective' AND (lot LIKE 'Blocco 1/%' OR lot LIKE 'Blocco 2-input/%')"""
        )
        for lot, ref, payload in rows:
            block = lot.split("/", 1)[0]
            row = json.loads(payload)
            # No independent coverage evidence is joined in this projection-only
            # census. Report both transitional compatibility and strict unknown
            # coverage, never pretend a profile result is visual certification.
            transitional = derive_page_status(row)
            strict = derive_page_status(row, coverage_assessment="unknown")
            totals[block] += 1
            for scenario, result in (
                ("compatibility", transitional),
                ("strict_no_independent_evidence", strict),
            ):
                key = (
                    block,
                    scenario,
                    result["comparison"]["legacy_functional"] or "missing",
                    result["comparison"]["legacy_delivery"],
                    result["state"],
                    result["reason"],
                    result["coverage_basis"],
                    str(result["review_history_present"]).lower(),
                )
                counts[key] += 1
                if key not in examples:
                    examples[key] = hashlib.sha256(
                        f"{expected_revision}:{lot}:{ref}".encode()
                    ).hexdigest()[:16]
    if set(totals) != {"Blocco 1", "Blocco 2-input"}:
        raise ValueError("Both expected blocks must be present")
    return {
        "schema": "nursind.page_status_shadow_census.v1",
        "workspace_revision": expected_revision,
        "scope": "effective projections only; strict case assumes no independently joined coverage",
        "page_totals": dict(totals),
        "dimensions": [
            "block",
            "scenario",
            "old_functional",
            "old_delivery",
            "canonical_state",
            "reason",
            "coverage_basis",
            "review_history_present",
        ],
        "transitions": [
            {"dimensions": list(k), "pages": n, "example_hash": examples[k]}
            for k, n in sorted(counts.items())
        ],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace", type=Path, required=True)
    parser.add_argument("--revision", type=int, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    if args.out.exists():
        raise FileExistsError(args.out)
    result = census(args.workspace, args.revision)
    # Exclusive creation; no accidental overwrite of an existing receipt.
    with args.out.open("x", encoding="utf-8") as file:
        json.dump(result, file, ensure_ascii=False, indent=2)
        file.write("\n")


if __name__ == "__main__":
    main()
