"""Read immutable indexes and selected Workspace bindings before opening any PDF."""
from contextlib import contextmanager, closing
import csv
import gzip
import json
from pathlib import Path
import sqlite3

from core.pipeline.fingerprints import file_digest
from core.workspace.medium_campaign.checks import Hold, need, safe, seal
from core.workspace.medium_campaign import ledger, quarantine


@contextmanager
def snapshot(path, expected):
    path = safe(path)
    wal = Path(str(path)+"-wal")
    def stamp():
        need(not wal.exists() or safe(wal).stat().st_size == 0, "workspace_busy")
        return path.stat().st_mtime_ns, path.stat().st_size
    old = stamp()
    with closing(sqlite3.connect(path.as_uri()+"?mode=ro&immutable=1", uri=True)) as db:
        db.execute("pragma query_only=ON")
        db.execute("pragma temp_store=MEMORY")
        revision, = db.execute("SELECT value FROM metadata WHERE key='revision'").fetchone()
        need(int(revision) == expected, "workspace_changed")
        yield db
        need(stamp() == old, "workspace_changed")


def document_index(db, digests):
    refs = {sha: [] for sha in digests}
    for lot, doc, sha in db.execute("SELECT lot,id,json_extract(payload,'$.source_digest') FROM documents"):
        if sha in refs:
            refs[sha].append((lot, doc))
    return refs


def binding(db, row, revision, *, documents=None, extracted=None, root=None, overlays=None):
    sha, number = row["sha256"], row["physical_page"]
    # Count references in the entire current Workspace, not just the manifest lot.
    if documents is None:
        documents = document_index(db, {sha})
    matches = [(lot, doc, *record) for lot, doc in documents[sha] for record in db.execute("""
        SELECT ref,json_extract(payload,'$.geometry'),
               json_extract(payload,'$.integration_context.spatial_context')
        FROM pages WHERE lot=? AND doc=? AND number=?""", (lot, doc, number))]
    need(len(matches) == len(row["aliases"]) == 1, "workspace_cardinality")
    (lot, doc, ref, geometry, saved), = matches
    need(lot == row["aliases"][0]["lot"], "workspace_alias")
    (raw,), = db.execute("SELECT payload FROM explorer_projection "
                         "WHERE lot=? AND ref=? AND stage='effective'", (lot, ref))
    a = json.loads(raw)
    need(a["source_sha256"] == sha and a["page"] == number and a["ref"] == ref, "effective_binding")
    need(not any(a.get(f) for f in ("manual_reviewed", "manual_classification", "manual_closed"))
         and not ((a.get("event_coverage") or {}).get("not_recovered_reasons") or {}).get("manual_override"),
         "manual_review")
    need(a["review_status"] == "ok" and a["history_scope"] == "reviewed" and a["page_state"],
         "review_not_resolved")
    # A previous manual integration can also be stored as history, including inactive history.
    need(not db.execute("SELECT 1 FROM sources WHERE lot=? AND ref=? AND (kind='review' OR origin='manual')",
                        (lot, ref)).fetchone(), "manual_source")
    need(not db.execute("SELECT 1 FROM canonical_review_history WHERE lot=? AND ref=?",
                        (lot, ref)).fetchone(), "history_hold")
    geo, layout = json.loads(geometry), json.loads(saved)
    angle = layout.get("rotation_ccw", 0)
    need(geo["layout_revision"] == seal(layout) and geo.get("rotation_ccw") in (None, angle)
         and layout["page_no"] == number, "layout_changed")
    if root is not None:
        path = safe(root/doc)
        need(path.is_relative_to(root/"runs"), "extracted_path")
        if doc not in extracted:
            old = json.loads(path.read_bytes())
            need(old["extraction"]["source_sha256"] == sha, "extracted_source")
            seq = old["layout"]["pages"]
            extracted[doc] = {page["page_no"]: seal(page) for page in seq}
            need(len(seq) == len(extracted[doc]), "extracted_duplicates")
        if extracted[doc].get(number) != geo["layout_revision"]:
            need(number in extracted[doc] and overlays is not None, "extracted_layout_mismatch")
            from core.workspace.medium_overlay import overlay_revision
            try:
                revision_hash = overlay_revision(path=path, lot=lot, sha=sha, number=number,
                                                 layout=layout, cache=overlays)
            except ValueError as exc:
                raise Hold(str(exc)) from None
            need(revision_hash == geo["layout_revision"], "overlay_layout_mismatch")
    geo["rotation_ccw"] = angle
    return dict(geometry=geo, current_review_evidence=True, revision=revision,
                previous_ocr_engine=layout.get("ocr_engine"), effective_state=a["page_state"],
                functional_state=a["state"], scope=a["history_scope"], operational_recovery=False)


def _protected(path, checksum, column):
    need(file_digest(safe(path)) == checksum, "protection_file_changed")
    with path.open(encoding="utf-8-sig", newline="") as stream:
        return {r[column] for r in csv.DictReader(stream, delimiter=";")}


def isolated(paths, *, retiring_keys=None):
    for row in ledger.load(paths.campaign/"campagna.json"):
        if row["history"][-1] in (quarantine.PENDING, quarantine.TERMINAL):
            yield from row[quarantine.PENDING]["entries"].items()
            continue
        entries = row.get("isolation", {}).get("entries", {})
        if not entries:
            continue
        current = retiring_keys == row["plan"]["keys"] and row["history"][-1] == "downloaded"
        need(current or row["history"][-1] == "cleaned", "unresolved_hold")
        for key, entry in entries.items():
            sha, page = key.split("-")
            need(not safe(paths.medium/"pages"/sha/f"{int(page):05d}.json.gz").exists(), "held_receipt")
            if not current:
                yield key, entry


def live_exclusions(paths, keys, *, retiring=False):
    root = paths.medium
    need(safe(root/"worker.lock").is_file() and not any((root/"pages").rglob("*.part")), "pending_artifacts")
    reservations = safe(root/"gpu-reservations")
    held = set(json.loads(safe(root/"gpu-holds.json").read_bytes()))
    held.update(k for k, _ in isolated(paths, retiring_keys=keys if retiring else None))
    failed = json.loads(safe(root/"failures.json").read_bytes())
    held.update(k.replace(":", "-") for k in failed)
    for key in keys:
        need(key not in held and not safe(reservations/key).exists(), "live_hold")
        if not retiring:
            sha, page = key.split("-")
            need(not safe(root/"pages"/sha/f"{int(page):05d}.json.gz").exists(), "prior_receipt")


def qualify(plan, paths, selection, *, retiring=False):
    from core.workspace.attendance_medium import archive_index
    live_exclusions(paths, plan["keys"], retiring=retiring)
    blocked = _protected(paths.archive, plan["archive"], "key")
    blocked.update(_protected(paths.archive.parents[1]/"REVISIONI.csv", plan["reviews"], "chiave"))
    need(file_digest(paths.medium/"manifest.jsonl.gz") == plan["manifest"]
         and file_digest(paths.medium/"kaggle-plan-b"/"review-exclusion-20261228.json")
         == plan["exclusions"], "inventory_changed")
    root, rows, scope = archive_index(paths.medium)
    if selection is not None:
        need(seal(selection) == plan["selection"], "selection_not_attested")
        need(selection["revision"] == plan["revision"] and selection["keys"] == plan["keys"]
             and selection["holds_checked"] is True and selection["prior_runs_checked"] is True,
             "qualification_missing")
        blocked.update(selection["pending"])
        blocked.update(selection["reserved"])
        blocked.update(selection["reusable"])
    output = {}
    with snapshot(paths.workspace, plan["revision"]) as db:
        documents = document_index(db, {k.split("-")[0] for k in plan["keys"]})
        extracted, overlays = {}, {}
        for key in plan["keys"]:
            sha, n = key.split("-")
            row = rows[sha, int(n)]
            need(key not in blocked and not row["blind"] and len(row["aliases"]) == 1,
                 "protected_or_reserved")
            decision = scope["decisions"][key]
            need(decision["scope"] in ("eligible", "protected") and not decision.get("archived_at_cutover")
                 and decision.get("current_ref"), "history_or_previous")
            need(any(db.execute("SELECT 1 FROM pages WHERE lot=? AND doc=? AND number=? AND ref=?",
                                (lot, doc, int(n), decision["current_ref"])).fetchone()
                     for lot, doc in documents[sha]), "stale_reference")
            output[key] = (row, binding(db, row, plan["revision"], documents=documents,
                                        extracted=extracted, root=paths.root, overlays=overlays))
    return output


def previous_images(medium, selection, progress):
    rgb = set(selection["held_rgb"])
    models = set(selection["held_models"])
    receipts = list((medium/"pages").glob("*/*.json.gz"))
    mappings = list((medium/"shards").glob("*/mapping.local.json"))
    reservations = list(safe(medium/"gpu-reservations").iterdir())
    claims = {}
    progress.phase("Medium | indicizzazione impronte", total=len(receipts)+len(mappings)+len(reservations))
    for path in receipts:
        with gzip.open(safe(path), "rb") as stream:
            value = json.load(stream)
        rgb.add(value["frame"]["original_rgb_sha256"])
        models.add(value["prediction"]["model_rgb_sha256"])
        progress.advance()
    for path in mappings:
        value = json.loads(safe(path).read_bytes())
        for token, item in value["rows"].items():
            row = item["row"]
            claims[path.parent.name, token] = f"{row['sha256']}-{row['physical_page']}"
            rgb.add(item["frame"]["original_rgb_sha256"])
        progress.advance()
    for path in reservations:
        claim = json.loads(safe(path).read_bytes())
        need(claims.get((claim["shard"], claim["opaque"])) == path.name, "reservation_mismatch")
        progress.advance()
    return rgb, models
