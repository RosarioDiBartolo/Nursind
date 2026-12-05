"""Read-only local API for the React page inspector."""
from __future__ import annotations
import argparse
import csv
import json
import re
import sys
from collections import defaultdict
from functools import lru_cache
from threading import RLock
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse, parse_qs

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))
from core.events.extraction.versioning import MANIFEST_NAME, current_parser, version_status, page_parser_run

class PublicationChanged(RuntimeError):
    """The lot is being published; keep the last consistent view."""


def file_version(path):
    try:
        stat = path.stat()
        return (stat.st_mtime_ns, stat.st_ctime_ns, stat.st_size, stat.st_ino)
    except FileNotFoundError:
        return None


def csv_rows(path):
    if path.is_file():
        with path.open(encoding="utf-8-sig", newline="") as stream:
            yield from csv.DictReader(stream)

def read_json(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))

def basename(value):
    return str(value or "").replace("\\", "/").rsplit("/", 1)[-1]

def box(item):
    try:
        coords = [float(item[k]) for k in ("x0", "y0", "x1", "y1")]
    except (KeyError, TypeError, ValueError):
        return None
    return coords if coords[2] > coords[0] and coords[3] > coords[1] else None

def union(boxes):
    boxes = [b for b in boxes if b]
    return [min(b[0] for b in boxes), min(b[1] for b in boxes),
            max(b[2] for b in boxes), max(b[3] for b in boxes)] if boxes else None

class Catalog:
    def __init__(self, runs, pdf_root=None):
        root = Path(runs).resolve()
        self.lots = {}
        self.lock = RLock()
        self.pdf_names = defaultdict(list)
        if pdf_root:
            for path in Path(pdf_root).resolve().rglob("*.pdf"):
                self.pdf_names[path.name.casefold()].append(path)
        # Index canonical documents even before extract_events has run.
        for path in root.rglob("documents"):
            if not (path / "docs").is_dir():
                continue
            base = path.parent
            rel = base.relative_to(root)
            if not any(part.startswith(".") for part in rel.parts):
                self.lots[rel.as_posix()] = base

    def revision(self, lot):
        base = self.lots[lot]
        if (base / ".publication/pending.json").exists() or (base / "events/.publication/pending.json").exists():
            raise PublicationChanged()
        paths = ("events/pages.csv", "events/events.csv", "events/page_evidence.jsonl",
                 "events/" + MANIFEST_NAME, "documents/docs")
        version = tuple(file_version(base / path) for path in paths)
        if (base / ".publication/pending.json").exists() or (base / "events/.publication/pending.json").exists():
            raise PublicationChanged()
        return version

    def parser_version(self, lot, current=None):
        current = current or current_parser()
        base = self.lots[lot] / "events"
        path = base / MANIFEST_NAME
        manifest = read_json(path) if path.is_file() else None
        return {"current": current, "run": manifest,
                "status": version_status(manifest, current, has_output=(base / "pages.csv").is_file())}

    def consistent(self, lot, read):
        # A revision identifies all artifacts in a lot, not just one CSV.
        # Retry only on the next client request if publication races a read.
        with self.lock:
            before = self.revision(lot)
            try:
                result = read(before)
            except (OSError, ValueError, KeyError):
                if self.revision(lot) != before:
                    raise PublicationChanged() from None
                raise
            if self.revision(lot) != before:
                raise PublicationChanged()
            return result

    def documents(self, lot):
        return self.consistent(lot, lambda version: self._documents(lot, version))

    @lru_cache(maxsize=8)
    def _documents(self, lot, version):
        base = self.lots[lot]
        docs = {}
        for row in csv_rows(base / "events/pages.csv"):
            key = basename(row.get("source_doc_json"))
            if not key:
                continue
            doc = docs.setdefault(key, dict(id=key, name=row.get("source_file_name") or key,
                                             employee=row.get("source_employee"), pages={}))
            doc["pages"][int(row["page_no"])] = row
        for path in (base / "documents/docs").glob("*.json"):
            if path.name in docs:
                continue
            try:
                payload = read_json(path)
                source = payload["source"]
                count = int(payload["document"]["page_count"])
            except (OSError, ValueError, KeyError, TypeError):
                continue
            docs[path.name] = dict(id=path.name, name=source.get("file_name") or path.name,
                employee=source.get("employee"),
                pages={n: {"quality_state": "NOT_PROCESSED", "review_required": "True"}
                       for n in range(1, count + 1)})
        return docs

    def payload(self, lot, key, version=None):
        doc = (self.documents(lot) if version is None else self._documents(lot, version))[key]
        path = self.lots[lot] / "documents/docs" / basename(key)
        return read_json(path), doc

    def pdf(self, lot, key, version=None):
        payload, doc = self.payload(lot, key, version)
        source = payload.get("source", {})
        path = Path(source.get("drive_path") or "")
        if source.get("local") and path.is_absolute() and path.is_file() and path.suffix.lower() == ".pdf":
            return path
        # Filename-only matches are not safe: require the user to select the
        # exact PDF manually instead of silently showing a similarly named one.
        return None

    @lru_cache(maxsize=4)
    def evidence(self, lot, version):
        path = self.lots[lot] / "events/page_evidence.jsonl"
        result = {}
        if path.is_file():
            with path.open(encoding="utf-8") as stream:
                for line in stream:
                    row = json.loads(line)
                    result[row["page_ref"]] = row
        return result

    @lru_cache(maxsize=4)
    def events(self, lot, version):
        result = defaultdict(list)
        for row in csv_rows(self.lots[lot] / "events/events.csv"):
            result[(basename(row.get("source_doc_json")), int(row["source_page_no"]))].append(row)
        return result

    def page(self, lot, key, number):
        return self.consistent(lot, lambda version: self._page(lot, key, number, version))

    def _page(self, lot, key, number, version):
        payload, doc = self.payload(lot, key, version)
        diagnostic = dict(doc["pages"][number])
        provenance = self.parser_version(lot)
        if diagnostic.get("quality_state") == "NOT_PROCESSED":
            provenance = {**provenance, "status": "not_processed", "run": None}
        elif provenance["run"]:
            original = page_parser_run(provenance["run"], diagnostic.get("page_ref"))
            provenance = {**provenance, "run": original,
                          "status": version_status(original, provenance["current"], has_output=True)}
        run = provenance["run"] or {}
        diagnostic.update(parser_version=run.get("parser_version"),
                          parser_fingerprint=run.get("parser_fingerprint"),
                          parser_run_id=run.get("run_id"))
        page = next((p for p in payload.get("layout", {}).get("pages", [])
                     if int(p["page_no"]) == number), {})
        trace = self.evidence(lot, version).get(diagnostic.get("page_ref"), {})
        events = self.events(lot, version).get((key, number), [])
        overlays = []
        def add(kind, label, coords, detail, origin):
            if coords and len(coords) == 4 and coords[2] > coords[0] and coords[3] > coords[1]:
                overlays.append(dict(id=len(overlays), kind=kind, label=label,
                                     bbox=coords, detail=detail, origin=origin))
        words = page.get("words", [])
        lines = page.get("lines", [])
        by_word = {w.get("word_index"): w for w in words}
        by_line = {l.get("line_id"): l for l in lines}
        for item in words:
            add("words", item.get("text", ""), box(item), item, "layout")
        for item in lines:
            add("lines", item.get("text", ""), box(item), item, "layout")
        for table in page.get("tables", []):
            add("tables", "Tabella", box(table), table, "layout")
            for cell in table.get("cells", []):
                add("cells", cell.get("text", ""), box(cell), cell, "layout")
        for table in trace.get("inferred_tables", []):
            add("inferred_tables", "Regione tabellare stimata", table.get("bbox"), table, table["origin"])
            for cell in table.get("cells", []):
                add("inferred_cells", f"{cell['direction']} {cell['slot']}", cell.get("bbox"), cell, cell["origin"])
        unlocated = []
        event_boxes = {}
        for event in events:
            line = by_line.get(event.get("source_line_id"), {})
            lw = [by_word[i] for i in line.get("word_indices", []) if i in by_word]
            anchor = re.search(r":w(\d+)(?:-(\d+))?$", event.get("source_event_ref", ""))
            coords = None
            if anchor:
                a, b = int(anchor[1]), int(anchor[2] or anchor[1])
                if 0 <= a <= b < len(lw):
                    coords = union(box(w) for w in lw[a:b+1])
            if coords:
                if event.get("event_id"):
                    event_boxes[("id", event["event_id"])] = coords
                if event.get("source_event_ref"):
                    event_boxes[("ref", event["source_event_ref"])] = coords
            if not coords:
                unlocated.append(event)
            add("events", f"{event.get('event_kind')} {event.get('event_time_hhmm')}",
                coords, event, "reconstructed from source word anchor")
        for item in trace.get("parser_trace", []):
            add("trace", f"{item.get('direction')} {item.get('time')}", item.get("bbox"), item, "parser trace")
        for item in trace.get("columns", []):
            add("columns", item.get("text"), item.get("bbox"), item, "printed column header")
        for item in trace.get("rows", []) + trace.get("labels", []):
            add("labels", item.get("kind"), item.get("bbox"), item, "independent evidence")
        period = trace.get("page_date")
        if period:
            for item in period.get("anchors", []):
                add("page_date", f"{period['month']:02d}/{period['year']}",
                    item.get("bbox"), {**item, "year": period["year"], "month": period["month"],
                                      "source": period["source"]}, "page date evidence")
        for item in trace.get("row_date_evidence", []):
            add("row_dates", item.get("date") or item.get("text"),
                item.get("bbox"), item, "printed row date evidence")
        unlocated_candidates = []
        for item in trace.get("punches", []):
            if item.get("status") != "matched":
                if not item.get("bbox"):
                    unlocated_candidates.append(item)
                add("candidates", item.get("text"), item.get("bbox"), item, "independent evidence")
        ambiguities = []
        for i, item in enumerate(trace.get("uncertain", [])):
            detail = dict(item)
            coords = item.get("bbox")
            if coords and len(coords) == 4 and coords[2] > coords[0] and coords[3] > coords[1]:
                origin = "signal coordinates"
            else:
                coords = box(by_line.get(item.get("line_id"), {}))
                origin = "source line fallback" if coords else "coordinates unavailable"
            detail["display_geometry"] = origin
            label = item.get("text") or item.get("time") or "Segnale orario incerto"
            issue = dict(id=f"ambiguity:{i}", kind="ambiguities", label=label,
                         bbox=coords, detail=detail, origin=origin)
            ambiguities.append(issue)
            if coords:
                overlays.append(issue)
        validation = trace.get("validation")
        validation_issues = []
        for i, item in enumerate((validation or {}).get("issues", [])):
            detail = dict(item)
            row_issue = item.get("kind") == "unmatched_daily_row"
            kind = "unmatched_rows" if row_issue else "unsupported_events"
            coords = item.get("bbox") if row_issue else (
                event_boxes.get(("id", item.get("event_id"))) or
                event_boxes.get(("ref", item.get("source_event_ref"))))
            label = (item.get("text") or "Riga giornaliera") if row_issue else (
                f"{item.get('direction') or ''} {item.get('time') or ''}".strip() or "Evento")
            detail["bbox"] = coords
            origin = "independent daily row" if row_issue else "output event validation"
            before = len(overlays)
            add(kind, label, coords, detail, origin)
            validation_issues.append(overlays[-1] if len(overlays) > before else
                dict(id=f"validation:{i}", kind=kind, label=label, bbox=None,
                     detail=detail, origin=origin))
        return dict(width=page.get("width"), height=page.get("height"), diagnostic=diagnostic,
                    validation_metrics=(validation or {}).get("metrics"),
                    validation_issues=validation_issues, ambiguities=ambiguities,
                    validation_available=validation is not None,
                    parser_provenance=provenance,
                    row_dates=trace.get("row_dates"), page_date=period,
                    row_date_evidence=trace.get("row_date_evidence"),
                    trace_days=sorted({item["day"] for item in trace.get("parser_trace", [])
                                       if isinstance(item.get("day"), int)}),
                    unlocated_candidates=unlocated_candidates, overlays=overlays, events=events, unlocated=unlocated, pdf=bool(self.pdf(lot, key, version)),
                    source_link=payload.get("source", {}).get("file_link"), trace_available=bool(trace),
                    tables_available=bool(page.get("tables")), inferred_tables_available=bool(trace.get("inferred_tables")))

def serve(catalog, port):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            url = urlparse(self.path)
            q = {k: v[0] for k, v in parse_qs(url.query).items()}
            try:
                if url.path == "/api/lots":
                    result = sorted(catalog.lots)
                elif url.path == "/api/revision":
                    current = current_parser()
                    result = catalog.consistent(q["lot"], lambda version: {
                        "revision": [version, current["code_fingerprint"], current["calendar_year"]],
                        "parser_provenance": catalog.parser_version(q["lot"], current)})
                elif url.path == "/api/versions":
                    current = current_parser()
                    result = {}
                    for lot in catalog.lots:
                        try:
                            result[lot] = catalog.consistent(lot, lambda _: catalog.parser_version(lot, current))
                        except PublicationChanged:
                            result[lot] = {"status": "publishing"}
                elif url.path == "/api/documents":
                    result = list(catalog.documents(q["lot"]).values())
                elif url.path == "/api/page":
                    result = catalog.page(q["lot"], q["doc"], int(q["page"]))
                elif url.path == "/api/pdf":
                    path = catalog.pdf(q["lot"], q["doc"])
                    if not path:
                        self.send_error(404)
                        return
                    self.send_response(200)
                    self.send_header("Content-Type", "application/pdf")
                    self.send_header("Content-Length", str(path.stat().st_size))
                    self.end_headers()
                    with path.open("rb") as stream:
                        while chunk := stream.read(1024 * 1024):
                            self.wfile.write(chunk)
                    return
                else:
                    self.send_error(404)
                    return
                data = json.dumps(result, ensure_ascii=False).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                self.wfile.write(data)
            except PublicationChanged:
                self.send_error(503, "Event publication in progress; retry shortly")
            except (KeyError, ValueError, OSError):
                self.send_error(404, "Artifact unavailable")
    ThreadingHTTPServer(("127.0.0.1", port), Handler).serve_forever()

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--runs", default="runs")
    parser.add_argument("--port", type=int, default=8765)
    args = parser.parse_args()
    serve(Catalog(args.runs), args.port)
