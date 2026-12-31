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


def _complete(row):
    # This producer tests pre-existing 24:00 punches after validating the
    # entire inventory and before writing the comparison-only partial field.
    return (row.get("inventory") == "ok" and row.get("masked") is False
            and "schema_hold" in row and row["schema_hold"] is None
            and ((row.get("hold") is None and row.get("partial") is False)
                 or (row.get("hold") == "midnight_24" and "partial" not in row)))


def _comparison_binding(pid, row, directory, scope, prompt, schema):
    if not re.fullmatch("AI-[a-f0-9]{12}", pid):
        raise ValueError("invalid comparison page ID")
    receipt = json.loads((directory / "receipts" / (pid + ".json")).read_bytes())
    position = receipt["index"]
    seal = hashlib.sha256(json.dumps(receipt, sort_keys=True).encode()
                          + json.dumps(schema).encode() + b"R5v1").hexdigest()
    if (row["receipt"] != seal or receipt["page_id"] != pid
            or receipt["state"] != "RECEIVED" or not receipt["ended"]
            or receipt["exit_code"] != 0 or receipt["diagnostic_only"] is not True
            or receipt.get("masked") is not False
            or any(receipt[k] != scope[k] for k in ("model", "provider"))
            or type(position) is not int or not 3 < position <= len(scope["pages"])
            or not scope["pages"][position - 1].startswith(pid[3:])
            or not scope["revision"] <= row["revision"] == receipt["revision"]
            or row["index"] != position or row["page"] != receipt["page"]
            or type(receipt["page"]) is not int or receipt["page"] < 1
            or not all(_digest(receipt.get(k)) for k in ("sha256", "source_sha", "response_sha256"))
            or hashlib.sha256((prompt + pid).encode()).hexdigest() != receipt["request_sha256"]):
        raise ValueError("invalid comparison receipt or assignment")
    # The second digest covers historical detail, not the current ref identity.
    aliases = [ref_sha for ref_sha, _ in row["aliases"]]
    if not aliases or not all(_digest(sha) for sha in aliases):
        raise ValueError("invalid comparison alias digest")
    key = f"{receipt['source_sha']}-{receipt['page']}"
    return key, (row["lot"], aliases[0], Counter(aliases), row["revision"], row.get("hold"))


def comparison_keys(inputs):
    bindings = {}
    for path, digest, folder in inputs:
        directory = Path(folder)
        with progress_operation("Coverage | sealed whole-page comparison") as progress:
            data = _sealed(Path(path), digest)
            scope = json.loads((directory / "scope.json").read_bytes())
            prompt = (directory / "prompt-integrale.txt").read_text(encoding="utf-8")
            schema, = (json.loads(line) for line in prompt.splitlines() if line.startswith('{"$schema"'))
            if not data or len({sid[:12] for sid in scope["pages"]}) != len(scope["pages"]):
                raise ValueError("empty comparison or ambiguous assignments")
            progress.phase("Coverage | comparison metadata", total=len(data))
            for pid, row in data.items():
                if _complete(row):
                    key, binding = _comparison_binding(pid, row, directory, scope, prompt, schema)
                    if bindings.setdefault(key, binding) != binding:
                        raise ValueError("conflicting whole-page comparisons")
                progress.advance()
    return bindings


def verify_comparison_aliases(bindings, actual, revision):
    for key, (lot, first, expected, version, _) in bindings.items():
        found = [(owner, hashlib.sha256(ref.encode()).hexdigest()) for owner, ref in actual.get(key, ())]
        if (version > revision or (lot, first) not in found
                or Counter(digest for _, digest in found) != expected):
            raise ValueError("comparison no longer matches Effective")
