"""Read a frozen campaign scope. No ingestion, publication or review decisions."""

from contextlib import closing, contextmanager
from functools import cached_property
import gzip
import json
from pathlib import Path
import re
import sqlite3
import zlib

from core.pipeline.fingerprints import fingerprint
from core.workspace.attendance_medium import archive_index
from core.workspace.saved_coverage_io import closed_outcomes, records

from .alignment import event_value

_KEY = re.compile(r"([0-9a-f]{64})-([1-9][0-9]*)")


def _stamp(path):
    stat = path.stat()
    return stat.st_ino, stat.st_mtime_ns, stat.st_size


def _workspace_stamp(path):
    if any(p.stat().st_size for p in path.parent.glob(path.name + "-wal")):
        raise ValueError("workspace_wal_pending")
    return _stamp(path)


@contextmanager
def snapshot(workspace, medium, archive, revision):
    workspace, medium, archive = map(lambda p: Path(p).resolve(), (workspace, medium, archive))
    if archive.name != "pages.csv":
        raise ValueError("expected_archive_pages")
    manual = archive.parent.parent / "REVISIONI.csv"
    guards = (manual, archive, archive.parent / "summary.json", medium / "manifest.jsonl.gz",
              medium / "kaggle-plan-b" / "review-exclusion-20261228.json")
    before = (_workspace_stamp(workspace), *map(_stamp, guards))
    excluded = set(closed_outcomes(archive.parent)) | {r["chiave"] for r in records(manual)}
    with closing(sqlite3.connect(workspace.as_uri() + "?mode=ro&immutable=1", uri=True)) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("PRAGMA temp_store=MEMORY")
        actual = db.execute("SELECT value FROM metadata WHERE key='revision'").fetchone()
        if not actual or int(actual[0]) != revision:
            raise ValueError("workspace_revision_changed")
        yield Source(db, archive_index(medium), excluded, revision)
        if before != (_workspace_stamp(workspace), *map(_stamp, guards)):
            raise ValueError("comparison_inputs_changed")


def page_allowed(effective):
    return not any(effective.get(f) for f in ("manual_reviewed", "manual_closed", "manual_classification")) and not (
        ((effective.get("event_coverage") or {}).get("not_recovered_reasons") or {}).get("manual_override")
    )


class Source:
    def __init__(self, db, index, excluded, revision):
        self.db = db
        self.root, self.rows, self.history = index
        self.excluded = excluded
        self.revision = revision

    @cached_property
    def documents(self):
        index = {}
        for lot, document, digest in self.db.execute(
            "SELECT lot,id,json_extract(payload,'$.source_digest') FROM documents"
        ):
            index.setdefault(digest, []).append((lot, document))
        return index

    def reference(self, key, *, previous=False):
        match = _KEY.fullmatch(key)
        if not match or key in self.excluded:
            return None
        digest, n = match[1], int(match[2])
        row = self.rows.get((digest, n))
        decision = self.history["decisions"].get(key, {})
        if (not row or row.get("blind") is not False or len(row["aliases"]) != 1
                or decision.get("scope") not in {"eligible", "protected"}
                or decision.get("archived_at_cutover") or not decision.get("current_ref")):
            return None
        ref = (row["aliases"][0]["lot"], decision["current_ref"])
        refs = [
            (lot, r) for lot, doc in self.documents.get(digest, ())
            for r, in self.db.execute(
                "SELECT ref FROM pages WHERE lot=? AND doc=? AND number=?", (lot, doc, n)
            )
        ]
        if refs != [ref] or self.db.execute(
            "SELECT 1 FROM canonical_review_history WHERE lot=? AND ref=? AND status LIKE 'HOLD%'", ref
        ).fetchone() or self.db.execute(
            "SELECT 1 FROM sources WHERE lot=? AND ref=? AND kind='review'", ref
        ).fetchone():
            return None
        # A previous page is context, never a request to revisit its manual integrations.
        if previous and self.db.execute(
            "SELECT 1 FROM sources WHERE lot=? AND ref=? AND (origin='manual' OR "
            "json_extract(payload,'$.source_origin') IN ('manual_integration','human_observation'))",
            ref,
        ).fetchone():
            return None
        results = self.db.execute(
            "SELECT payload FROM explorer_projection WHERE lot=? AND ref=? AND stage='effective'", ref
        ).fetchall()
        if len(results) != 1:
            return None
        effective = json.loads(results[0][0])
        if (effective["source_sha256"], effective["page"], effective["ref"]) != (digest, n, ref[1]):
            return None
        return (row, ref, effective) if page_allowed(effective) else None

    def historical(self, ref):
        raw, = self.db.execute("SELECT payload FROM detail_projection WHERE lot=? AND ref=?", ref).fetchone()
        page = json.loads(zlib.decompress(raw) if isinstance(raw, bytes) else raw)["page"]
        layout = page["integration_context"]["spatial_context"]
        if page["page_ref"] != ref[1] or fingerprint(layout) != page["geometry"]["layout_revision"]:
            raise ValueError("unbound_historical_layout")
        return page, layout

    def active(self, ref):
        ready = {i: event_value(json.loads(raw)) for i, raw in self.db.execute(
            "SELECT entity_id,payload FROM ready_projection WHERE lot=? AND ref=? ORDER BY entity_id", ref
        )}
        inputs = [
            json.loads(raw) for raw, in self.db.execute(
                "SELECT payload FROM sources WHERE lot=? AND ref=? AND active=1", ref
            )
        ]
        observations = [
            obs for src in sorted(inputs, key=fingerprint) if (src.get("source") or {}).get("type") == "ai"
            for page in src["pages"] for obs in page.get("observations", []) if obs.get("type") == "event"
        ]
        return ready, observations

    def receipt(self, row, layout):
        digest, number = row["sha256"], row["physical_page"]
        path = self.root / "pages" / digest / f"{number:05d}.json.gz"
        if path.is_symlink() or path.resolve() != path:
            raise ValueError("receipt_location_changed")
        with gzip.open(path, "rb") as stream:
            raw = stream.read(32 * 1024 * 1024 + 1)
        if len(raw) > 32 * 1024 * 1024:
            raise ValueError("receipt_too_large")
        return verify(json.loads(raw), row, layout, self.revision)


def verify(receipt, row, old, revision):
    """Validate a campaign receipt for complementary evidence only, never for operational use."""
    data = dict(receipt)
    seal = data.pop("receipt_sha256")
    binding, frame = data["binding"], data["frame"]
    new, = data["layout"]["pages"]
    if (fingerprint(data) != seal or data["schema"] != "nursind.diagnostic_page_ocr.v1"
            or data["input_manifest_row_sha256"] != fingerprint(row)
            or data["pdf_sha256"] != row["sha256"] or data["physical_page"] != row["physical_page"]
            or data["use"] != "diagnostic_only" or binding.get("operational_recovery") is not False
            or binding["revision"] != revision or data["producer_sha256"] != fingerprint(data["producer"])
            or data["producer"]["runtime"]["model"] != "PP-OCRv6 Medium"
            or data["outcome"] != ("read" if new["words"] else "no_text_recognized")):
        raise ValueError("invalid_diagnostic_receipt")
    if (binding["geometry"]["layout_revision"] != fingerprint(old)
            or frame["layout_revision"] != fingerprint(old)
            or new["page_no"] != old["page_no"] or new["page_no"] != row["physical_page"]
            or new["rotation_ccw"] != frame["rotation_ccw"] or new["rotation_ccw"] != old.get("rotation_ccw", 0)
            or [new["width"], new["height"]] != frame["oriented_points"]
            or new["ocr_engine"] != "PP-OCRv6-medium"):
        raise ValueError("unbound_diagnostic_layout")
    return new, seal
