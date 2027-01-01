"""Prove a saved approved OCR layout transition without changing either source."""

from hashlib import sha256
import json
from pathlib import Path
import re

from core.events.extraction.ocr_recovery_overlay import SCHEMA, apply_overlay
from core.pipeline.fingerprints import file_digest, fingerprint


def _check(condition, reason):
    if not condition:
        raise ValueError(reason)


def _paths(path, lot):
    # The approved identity is relative to the document directory of this lot.
    parts = lot.split("/")
    _check(path.is_absolute() and all(x not in ("", ".", "..") and "\\" not in x for x in parts)
           and tuple(path.parts[-len(parts)-4:-1]) == ("runs", *parts, "documents", "docs")
           and path.suffix == ".json", "overlay_document")
    return path.parents[2] / "ocr_recovery" / "approved.json", path.relative_to(path.parents[1])


def _load(path, cache):
    _check(path.resolve(strict=True) == path and path.is_file(), "overlay_path")
    actual = file_digest(path)
    if path not in cache:
        raw = path.read_bytes()
        _check(sha256(raw).hexdigest() == actual, "overlay_changed")
        cache[path] = actual, json.loads(raw)
    digest, data = cache[path]
    _check(digest == actual, "overlay_changed")
    return data


def _entries(report, lot, document, file_id, sha, number):
    _check(report["schema"] == SCHEMA and report["lot"] == lot, "overlay_register")
    selected = []
    seen = set()
    for entry in report["edits"]:
        identity = entry["identity"]
        if identity["page_no"] != number:
            continue
        same = (identity["file_id"] == file_id, identity["source_digest"] == sha,
                Path(identity["document"]) == document)
        if not any(same):
            continue
        _check(all(same) and identity["lot"] == lot and type(identity["page_no"]) is int,
               "overlay_identity")
        index = entry["word_index"]
        _check(type(index) is int and index >= 0 and index not in seen
               and entry["kind"] in {"corroborated", "visual_change"} and entry["review_ref"],
               "overlay_entry")
        selected.append(entry)
        seen.add(index)
    _check(selected, "overlay_missing")
    return selected


def _replay(path, lot, sha, number, layout, cache):
    approved, document = _paths(path, lot)
    data = _load(path, cache)
    file_id = data["source"]["file_id"]
    _check(file_id and data["extraction"]["source_sha256"] == sha
           and re.fullmatch("[0-9a-f]{64}", sha) and type(number) is int and number > 0,
           "overlay_source")
    original, = [p for p in data["layout"]["pages"] if p["page_no"] == number]
    _check(type(original["page_no"]) is int and type(layout["page_no"]) is int
           and layout["page_no"] == number and not any("ocr_recovery" in w for w in original["words"]),
           "overlay_page")
    indices = [w["word_index"] for w in original["words"]]
    _check(all(type(i) is int and i >= 0 for i in indices) and len(indices) == len(set(indices)),
           "overlay_indices")
    entries = _entries(_load(approved, cache), lot, document, file_id, sha, number)
    # Reuse the canonical, source-bound transform on this physical page only.
    payload = dict(source={"file_id": file_id}, extraction={"source_sha256": sha}, layout={"pages": [original]})
    result = apply_overlay(payload, entries, source_doc=document)["layout"]["pages"][0]
    revision = fingerprint(result)
    _check(result == layout and revision == fingerprint(layout), "overlay_layout")
    _check(all(file_digest(p) == cache[p][0] for p in (path, approved)), "overlay_changed")
    return revision


def overlay_revision(*, path: Path, lot: str, sha: str, number: int, layout: dict, cache: dict) -> str:
    """Return only the exact reproduced revision. The caller owns a fresh cache per qualification."""
    try:
        return _replay(path, lot, sha, number, layout, cache)
    except (OSError, KeyError, TypeError, IndexError, AttributeError, ValueError, RuntimeError) as exc:
        # Keep filesystem paths and document contents out of the coordinator's diagnostics.
        code = (str(exc) if isinstance(exc, ValueError) and re.fullmatch("overlay_[a-z]+", str(exc))
                else "overlay_invalid")
        raise ValueError(code) from None
