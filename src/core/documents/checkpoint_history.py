"""Locate source-bound checkpoints in the existing task journal and legacy namespaces."""
from contextlib import closing
import json
import re
import sqlite3
from pathlib import Path

from core.documents.versioning import PAGE_CHECKPOINT_CONTRACT
from core.pipeline.completion import track_progress
from core.pipeline.fingerprints import fingerprint


def known_legacy_signatures(out):
    # Old opaque namespace hashes can be decoded only with a known signature.
    paths = list((Path(out) / "docs").glob("*.json"))
    signatures = set()
    for path in track_progress(paths, total=len(paths), stage="Discover legacy extraction signatures"):
        try:
            # Signature is a lookup hint, not integrity evidence. Canonical
            # metadata precedes large page layouts; avoid hydrating old OCR.
            with path.open("rb") as stream:
                prefix = stream.read(65536)
            signatures.update(match.decode("ascii") for match in
                              re.findall(rb'"(?:signature|implementation_signature)"\s*:\s*"([0-9a-f]{64})"', prefix))
        except (OSError, ValueError):
            continue
    return sorted(signatures)


def _journal_scopes(db):
    """Yield identified task scopes in journal update order."""
    for kind, state, raw in db.execute(
        "SELECT kind,state,identity_json FROM tasks WHERE "
        "kind IN ('extract_pages','assemble') "
        "AND identity_json IS NOT NULL ORDER BY updated"
    ):
        try:
            identity = json.loads(raw)
            base = identity[0]
            file_id, source_hash, contract, force = base
            if contract == PAGE_CHECKPOINT_CONTRACT:
                yield kind, state, base
        except (ValueError, TypeError, IndexError):
            continue


def checkpoint_bases(store):
    """Newest explicitly identified scope per source from the existing journal."""
    return {(base[0], base[1]): base for _, _, base in _journal_scopes(store.db)}


def pending_refreshes(out):
    """Do not let a still-published old artifact hide an unfinished explicit refresh."""
    path = Path(out) / ".tasks/tasks.sqlite"
    if not path.is_file():
        return {}
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        if "identity_json" not in {row[1] for row in db.execute("PRAGMA table_info(tasks)")}:
            return {}
        latest, completed = {}, set()
        for kind, state, base in _journal_scopes(db):
            latest[base[0]] = base
            if kind == "assemble" and state == "completed":
                completed.add(fingerprint(base))
        return {file_id: base[1] for file_id, base in latest.items()
                if base[3] and fingerprint(base) not in completed}


def legacy_journal_directories(store, root, docs):
    """Recover old range locations when the journal still proves source binding.

    Old task identity hashes were opaque. An old inspection must postdate the
    latest acquisition and predate the range result; otherwise its source is
    not positively attributable to that acquisition.
    """
    sources = {fingerprint(["acquire", doc["file_id"]]): doc["file_id"] for doc in docs}
    found = {}
    rows = store.db.execute(
        """SELECT a.task_id, a.result, i.result, r.result
           FROM tasks r JOIN tasks i ON i.task_id=json_extract(r.dependencies, '$[0]')
           JOIN tasks a ON a.task_id=json_extract(i.dependencies, '$[0]')
           WHERE r.kind='extract_pages' AND r.identity_json IS NULL
             AND a.kind='acquire' AND i.kind='inspect'
             AND a.state='completed' AND i.state='completed'
             AND a.updated <= i.updated AND i.updated <= r.updated
             AND r.result IS NOT NULL"""
    )
    for acquisition_id, acquired, inspected, result in rows:
        try:
            file_id = sources[acquisition_id]
            acquired, inspected, result = map(json.loads, (acquired, inspected, result))
            if acquired["path"] != inspected["path"]:
                continue
            folder = Path(result["artifact"]).parent.resolve()
            if folder.parent != (root / "pages").resolve() or not folder.is_dir():
                continue
            key = (file_id, acquired["sha256"])
            found.setdefault(key, set()).add(str(folder))
        except (KeyError, ValueError, TypeError, OSError):
            continue
    return found


def page_namespace(root, doc, source_hash, force, bases, signatures, legacy_directories=None):
    file_id = doc["file_id"]
    normal = [file_id, source_hash, PAGE_CHECKPOINT_CONTRACT, None]
    prior = bases.get((file_id, source_hash), normal)
    selected = list(doc.get("_reprocess_pages", ()))
    if force and selected:
        # Descriptor persists the exact refresh scope in the journal.
        base = [*normal[:3], {"token": force, "pages": selected, "prior": fingerprint(prior)}]
    elif force:
        return [*normal[:3], force], [], []
    else:
        base = prior
    descriptor = base[3]
    if descriptor and not isinstance(descriptor, dict):
        return base, [], []
    previous = []
    selected = descriptor["pages"] if descriptor else []
    if descriptor:
        previous.append((str(root / "pages" / descriptor["prior"]), None))
    for signature in signatures:
        path = root / "pages" / fingerprint([file_id, source_hash, signature, None])
        if path.is_dir():
            previous.append((str(path), signature))
    known = {path for path, _ in previous}
    for path in sorted((legacy_directories or {}).get((file_id, source_hash), ())):
        if path not in known:
            previous.append((path, None))
    return base, previous, selected
