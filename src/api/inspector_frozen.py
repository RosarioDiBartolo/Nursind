"""Read a single sealed E2-W document and project only the requested page."""
from contextlib import closing
import json
import sqlite3
import zlib

from core.pipeline.fingerprints import fingerprint
from core.workspace.e2 import storage
from core.workspace.global_parser_replay import need

PRODUCER = "8ad62a77b33400b298952cf48aab9c19c6250b80a03af7279f4817941af9a482"


def overview(path):
    need(path.resolve() == path and path.stat().st_size < 262144, "progress_path")
    report = json.loads(path.read_bytes())
    need(report["producer"] == PRODUCER and report["revision"] == 3563, "producer")
    counts, totals = report["counts"], report["totals"]
    return dict(documents=report["documents"], total=report["total"],
                **{k: counts.get(k, 0) for k in ("computed", "migrated", "reused", "failed")},
                **{k: totals.get(k, 0) for k in ("refs", "errors", "PROTECTED", "HOLD_EDGE",
                                                 "HOLD_NEIGHBOR", "HOLD_DESKEW_FRAME")})


def selected(record, reading, layout, doc):
    need(record["producer"] == PRODUCER and record["revision"] == 3563
         and record["dep"] == fingerprint([record["state"], record["source"]]), "dependency")
    number = reading["page"]
    row, = (r for r in record["rows"] if r["page"] == number)
    page, = (p for p in record["pages"] if p["page"] == number)
    need(row["doc"] == doc and row["lot"] == reading["lot"] and row["ref"] == reading["ref"]
         and row["sha"] == reading["source_sha256"], "identity")
    if row["diagnostic"] or page["diagnostic"]:
        return dict(status="PROTECTED")
    traces = []
    for source, trace in page["traces"].items():
        need(source in ("medium", "published"), "source")
        aligned = trace["frame"] == layout
        if source == "medium":
            receipt = page["medium"]
            aligned = (reading.get("status") == "AVAILABLE"
                       and receipt["receipt_sha256"] == reading.get("receipt_sha256")
                       and receipt["previous_layout"] == layout
                       and receipt["layout"] == trace["frame"] == reading.get("layout_revision"))
        regions = [dict(id=r["roi"], decision=r["decision"], guard=r["guard"],
                        prior=bool(r["history"]), bbox=r["bbox"] if aligned else None,
                        gaps=r["gaps"]) for r in trace["regions"]]
        candidates = []
        for proposal in page["proposals"]:
            anchors = proposal["evidence"].get(source)
            if not anchors:
                continue
            boxes = []
            if aligned and len(anchors) == 1 and anchors[0]["frame"] == trace["frame"]:
                boxes = anchors[0]["boxes"] or []
            candidates.append(dict(stamp=proposal["stamp"], reason=proposal["status"], boxes=boxes))
        traces.append(dict(source=source, frame=trace["frame"], aligned=aligned,
                           reasons=trace["reasons"], searches=trace["searches"], rows=trace["rows"],
                           regions=regions, gaps=trace["gaps"], candidates=candidates))
    return dict(status="FROZEN" if str(reading["workspace_revision"]) == "3563" else "STALE",
                traces=traces)


def frozen(root, reading, layout):
    folder = root / "OP-E2-W"
    result = dict(status="UNAVAILABLE", revision=3563)
    try:
        result["progress"] = overview(folder / "progress.json")
        path = folder / "results.sqlite"
        need(path.resolve() == path, "results_path")
        doc, suffix = reading["ref"].rsplit("#p", 1)
        need(suffix == str(reading["page"]), "page")
        key = fingerprint([reading["lot"], doc])
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=.08)) as db:
            db.execute("PRAGMA query_only=ON")
            hit = db.execute("SELECT dep FROM results WHERE key=?", (key,)).fetchone()
            if not hit:
                return dict(result, status="PENDING")
            record = storage.read(db, key)
        if record:
            result.update(selected(record, reading, layout, doc))
    except (OSError, sqlite3.Error, ValueError, TypeError, KeyError, AttributeError, IndexError, zlib.error):
        pass
    return result
