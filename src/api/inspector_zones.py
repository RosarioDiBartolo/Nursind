"""Read one A2 checkpoint and one pinned archive page for Inspector."""
from contextlib import closing
from datetime import datetime, timezone
import gzip
import hashlib
import io
import json
import sqlite3
import zlib

from core.pipeline.fingerprints import fingerprint
from core.workspace.geometry_recovery import need, verify
from core.workspace.zone_index import SHA, ZoneIndex
from core.workspace.zone_receipts import checkpoint, ink

# Pin only after independent verification and coordinated publication.
CATALOG = None
ERRORS = (OSError, EOFError, ValueError, TypeError, KeyError, AttributeError,
          IndexError, sqlite3.Error, zlib.error, OverflowError)


def read(path, limit=4194304):
    need(path.resolve() == path, "receipt_path")
    with path.open("rb") as stream:
        raw = stream.read(limit + 1)
    need(len(raw) <= limit, "receipt_size")
    return raw


def archived(folder, key, pin):
    manifest = verify(json.loads(read(folder / "manifest.json", 262144)))
    need(manifest["checksum"] == pin and manifest["schema"] == "nursind.ink.catalog.v1", "pin")
    prefix = key[:2]
    if prefix not in manifest["shards"]:
        return None
    raw = read(folder / f"index-{prefix}.json")
    need(hashlib.sha256(raw).hexdigest() == manifest["shards"][prefix], "shard")
    item = json.loads(raw).get(key)
    if not item:
        return None
    name = f"{prefix}/{key}.json.gz"
    need(item.get("file") == name, "hold_or_path")
    with gzip.GzipFile(fileobj=io.BytesIO(read(folder / name))) as stream:
        payload = stream.read(16777217)
    need(len(payload) <= 16777216, "archive_size")
    value = json.loads(payload)
    need(value["checksum"] == item["checksum"], "archive_link")
    return value, datetime.fromtimestamp((folder / name).stat().st_mtime, timezone.utc).isoformat()


def load_a2(folder, key, reading, index):
    path = folder / "checkpoint.sqlite"
    need(path.resolve() == path, "checkpoint_path")
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=.1)) as db:
        row = db.execute("SELECT digest,policy,source,payload FROM pages WHERE k=? "
                         "AND lot=? AND status='complete'", (key, reading["lot"])).fetchone()
    if not row:
        return None
    digest, policy, source, blob = row
    decoder = zlib.decompressobj()
    page = json.loads(decoder.decompress(blob, 16777216))
    need(decoder.eof and not decoder.unused_data, "checkpoint_size")

    def load(roi):
        need(SHA.fullmatch(roi), "roi")
        return json.loads(read(folder / "regions" / (roi + ".json")))

    checkpoint(index, page, digest, policy, source, load)
    return source


def display_zones(root, reading, page, layout, warnings, pin=CATALOG):
    folder = root / "OP-E2-W" / "A2-night"
    pdf, number = reading["source_sha256"], reading["page"]
    key = f"{pdf}-{number}"
    medium = reading.get("layout_revision") if reading.get("status") == "AVAILABLE" else None
    effective = fingerprint(page)
    traces = []
    for name in ("A2", "INK"):
        index = ZoneIndex(pdf, number)
        try:
            if name == "A2":
                source = load_a2(folder, key, reading, index)
            else:
                if not pin:
                    continue
                value = archived(folder / "ink-3759-v4", key, pin)
                if not value:
                    continue
                value, file_time = value
                i = value["identity"]
                need(i["lot"] == reading["lot"] and
                     i["ref_sha"] == hashlib.sha256(reading["ref"].encode()).hexdigest(), "alias")
                source = i["effective"]
                ink(index, value, observed_at="File UTC " + file_time)
            for trace in index.traces(layout, medium):
                trace["historical"] = source != effective
                traces.append(trace)
        except ERRORS:
            warnings.append(name + " non disponibile o non verificabile")
    return traces
