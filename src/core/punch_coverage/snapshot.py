"""Read selected Workspace records in a pinned, short-lived SQLite read transaction."""

from contextlib import closing
import json
import sqlite3
import zlib

from core.pipeline.fingerprints import fingerprint
from core.punch_coverage.contract import Identity


def _load(runs, revision, selection):
    uri = (runs / ".workspace.sqlite").resolve().as_uri() + "?mode=ro"
    args = (selection["lot"], selection["ref"])
    with closing(sqlite3.connect(uri, uri=True, timeout=3)) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        metadata = dict(
            db.execute("SELECT key,value FROM metadata WHERE key IN ('schema','revision')")
        )
        if metadata.get("schema") != 1 or metadata.get("revision") != revision:
            raise ValueError("workspace_revision")
        raw = db.execute("SELECT payload FROM pages WHERE lot=? AND ref=?", args).fetchone()
        if raw is None:
            raise ValueError("missing_page")
        page = json.loads(raw[0])
        page["entities"] = [
            json.loads(r[0])
            for r in db.execute(
                "SELECT payload FROM parsed_entities WHERE lot=? AND ref=? ORDER BY ordinal", args
            )
        ]
        projection = db.execute(
            "SELECT payload FROM detail_projection WHERE lot=? AND ref=?", args
        ).fetchone()
        effective = json.loads(zlib.decompress(projection[0]))["page"] if projection else None
    return page, effective


def _identity(page, selection):
    source = page["integration_context"]["page"]
    g = page["geometry"]
    ref = selection["ref"]
    number = int(source["page_no"])
    if (
        source.get("source_mismatch")
        or page["page_ref"] != ref
        or source["page_ref"] != ref
        or not ref.endswith(f"#p{number}")
        or source["source_digest"] != selection["source_digest"]
        or (
            selection["layout_revision"] is not None
            and g["layout_revision"] != selection["layout_revision"]
        )
    ):
        raise ValueError("stale_page_identity")
    return Identity(
        fingerprint([selection["lot"], ref]),
        source["source_digest"],
        g["layout_revision"],
        number,
        g.get("rotation_ccw") or 0,
        g["width"],
        g["height"],
        g["coordinate_space"],
    )


def snapshot(runs, revision, selection):
    page, effective = _load(runs, revision, selection)
    identity = _identity(page, selection)
    layout = page["integration_context"].get("spatial_context")
    if layout and (
        layout["width"] != identity.width
        or layout["height"] != identity.height
        or int(layout["page_no"]) != identity.page_no
        or (layout.get("rotation_ccw") or 0) != identity.rotation_ccw
    ):
        raise ValueError("layout_frame_mismatch")
    stages = {"parsed": page}
    if effective is not None:
        if _identity(effective, selection) != identity:
            raise ValueError("stale_effective")
        stages["effective"] = effective
    return identity, layout or {}, stages
