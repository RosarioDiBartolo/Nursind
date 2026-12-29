"""Narrow the diagnostic overlay after detection, before sealed publication."""
from contextlib import closing
import hashlib
import json
import sqlite3
import zlib

from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation
from core.workspace import expected_punch_gaps as gaps
from core.workspace.geometry_justifications import retain_suspicions


def _read(path):
    return sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True)


def _filter(src, dst, lot, ref):
    prior = dst.execute("SELECT page_sha,gaps FROM candidate_pages WHERE lot=? AND ref=?",
                        (lot, ref)).fetchone()
    if not prior or "repeated_explicit_lane" not in prior[1]:
        return 0
    raw, = src.execute("SELECT payload FROM detail_projection WHERE lot=? AND ref=?", (lot, ref)).fetchone()
    digest, = dst.execute("SELECT detail_sha FROM census WHERE lot=? AND ref=?", (lot, ref)).fetchone()
    page = json.loads(zlib.decompress(raw))["page"]
    if (hashlib.sha256(raw).hexdigest() != digest or fingerprint(page) != prior[0]
            or page["page_ref"] != ref):
        raise ValueError("geometry_filter_binding_changed")
    original = json.loads(prior[1])
    kept = retain_suspicions(page, original)
    if len(kept) == len(original):
        return 0
    if kept:
        dst.execute("UPDATE candidate_pages SET gaps=?,count=? WHERE lot=? AND ref=?",
                    (json.dumps(kept, ensure_ascii=False), len(kept), lot, ref))
    else:
        dst.execute("DELETE FROM candidate_pages WHERE lot=? AND ref=?", (lot, ref))
    return len(original) - len(kept)


def filter_publication(workspace, previous, output, revision, visual_sha, *, scope=None):
    """Recheck only changed candidates, or explicit keys in a same-revision reclassification."""
    with closing(_read(workspace)) as src, closing(sqlite3.connect(output.resolve().as_uri() + '?mode=rw', uri=True)) as dst:
        src.execute("BEGIN")
        if gaps.snapshot_revision(src) != revision:
            raise ValueError("geometry_filter_revision_changed")
        dst.execute("ATTACH DATABASE ? AS prior", (previous.resolve().as_uri() + "?mode=ro",))
        if scope is None:
            keys = dst.execute("""SELECT c.lot,c.ref FROM main.candidate_pages c
                LEFT JOIN prior.candidate_pages p ON c.lot=p.lot AND c.ref=p.ref
                WHERE p.page_sha IS NOT c.page_sha OR p.gaps IS NOT c.gaps""").fetchall()
        else:
            keys = sorted(set(scope))
            if not keys:
                raise ValueError("empty_geometry_scope")
            for key in keys:
                if not dst.execute("SELECT 1 FROM main.census WHERE lot=? AND ref=?", key).fetchone():
                    raise ValueError("unknown_geometry_scope")
        removed = 0
        with progress_operation("Geometry | coded justifications", total=len(keys)) as progress:
            for lot, ref in keys:
                removed += _filter(src, dst, lot, ref)
                progress.advance()
        if removed:
            identity = gaps.cache_identity(dst, revision, visual_sha)
            dst.execute("UPDATE main.metadata SET value=? WHERE key='identity'", (identity,))
            dst.execute("UPDATE main.metadata SET value=CAST(value AS INTEGER)-? WHERE key='gaps'", (removed,))
            dst.commit()
        return removed
