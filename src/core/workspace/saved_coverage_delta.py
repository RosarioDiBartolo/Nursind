"""Verify explicitly approved whole-page reading indexes, never response contents."""
from collections import Counter
import hashlib
import json
from pathlib import Path
import re

from core.pipeline.progress import progress_operation


def _digest(value):
    return isinstance(value, str) and re.fullmatch("[a-f0-9]{64}", value)


def _sealed(path, expected):
    raw = path.read_bytes()
    if not _digest(expected) or hashlib.sha256(raw).hexdigest() != expected:
        raise ValueError("whole-page index or receipt digest mismatch")
    return json.loads(raw)


def _binding(item, row, directory):
    receipt = item["receipt"]
    sha, number = row["sha"], row["page"]
    pid = "AI-" + row["id"][:12]
    saved = _sealed(directory / "receipts" / (pid + ".json"), item["receipt_sha"])
    if (receipt != saved or saved["state"] != "RECEIVED"
            or saved["id"] != row["id"] or saved["page_id"] != pid
            or not _digest(sha) or type(number) is not int or number < 1
            or saved["source_sha"] != sha or saved["page"] != number
            or item["lot"] != row["lot"]
            or not all(_digest(saved.get(k)) for k in ("image_sha", "request_sha", "response_sha256"))):
        raise ValueError("whole-page receipt binding mismatch")
    aliases = {(lot, ref) for lot, ref in row["aliases"]}
    if (not aliases or len(aliases) != len(row["aliases"])
            or not any(lot == row["lot"] for lot, _ in aliases)
            or not all(lot and ref for lot, ref in aliases)):
        raise ValueError("invalid whole-page aliases")
    return f"{sha}-{number}", aliases


def approved_keys(inputs):
    """The supplied digest pins the request hashes after the operator checked the mandate."""
    approved = {}
    for path, digest in inputs:
        path = Path(path)
        directory = path.parent.parent
        with progress_operation("Coverage | sealed whole-page index") as progress:
            data = _sealed(path, digest)
            rows = _sealed(directory / "manifest.json", data["manifest_sha"])["rows"]
            by_id = {r["id"]: r for r in rows}
            identities = Counter((r["sha"], r["page"]) for r in rows)
            prefixes = Counter(r["id"][:12] for r in rows)
            seen = set()
            if not data["pages"]:
                raise ValueError("empty whole-page index")
            progress.phase("Coverage | whole-page receipts", total=len(data["pages"]))
            for item in data["pages"]:
                ident = item["receipt"]["id"]
                row = by_id.get(ident)
                if (not row or not _digest(ident) or ident in seen
                        or prefixes[ident[:12]] != 1 or identities[row["sha"], row["page"]] != 1):
                    raise ValueError("missing or ambiguous whole-page identity")
                seen.add(ident)
                key, aliases = _binding(item, row, directory)
                if item["status"] == "ok" and item["regions"] == []:
                    if approved.setdefault(key, aliases) != aliases:
                        raise ValueError("conflicting whole-page indexes")
                progress.advance()
    return approved
