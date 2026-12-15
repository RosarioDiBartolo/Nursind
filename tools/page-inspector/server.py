"""Local page-inspection API; only explicit annotations are writable."""
from __future__ import annotations
import argparse
import csv
import json
import logging
import os
import re
import sys
import traceback
from hashlib import sha256
from time import perf_counter
from uuid import uuid4
from collections import defaultdict
from functools import lru_cache
from threading import RLock
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse, parse_qs

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))
from core.explorer.diagnostics import continuation
from core.explorer.page_comparison import compare_layers, delivery_comparison
from core.explorer.block_overview import lot_overview, summarize_block, workload
from core.explorer.index_store import index_path
from core.semantic.models import event_pairing_status
from core.explorer.priorities import annotate, decision_priority
from core.semantic.diagnostics import diagnose
from core.semantic.delivery_gaps import page_selection
from core.semantic.gap_diagnostics import classify_gaps
from core.semantic.event_coverage import page_coverage
from core.semantic.issue_priorities import observation_priority, page_issue_priority
from core.explorer.storage import DocumentCache, file_version
from core.explorer.review import ReviewIndex, resolve
from core.integration.ai_review_state import INPUT as AI_INPUT
from core.drive.logging_utils import setup_logging
from core.pipeline.progress import progress_operation
from core.tools.inspector_annotations import AnnotationStore
from core.tools.inspector_pdf import RemotePDFCache, remote_pdf_id, SourcePDFError
from core.semantic.inspection import available_generations, page_projection
from core.integration.page_revisions import submit_page_revision
from core.integration.entity_revisions import submit_entity_revision
from core.integration.manual_period import period_status, submit_period, history_entries, pending_entries
from core.semantic.merge import merge_integrations
from core.semantic.manual_gap_review import REVIEWS, load_reviews, apply_page, submit_review
from core.semantic.publication import generation, read_page, manifest
from core.semantic.source import parser_manifest, pending_path, source_receipt
from core.pipeline.fingerprints import file_digest
from core.events.extraction.versioning import MANIFEST_NAME, PARSER_VERSION, current_parser, version_status, page_parser_run

logger = logging.getLogger(__name__)
remote_pdf_cache = RemotePDFCache(Path(__file__).resolve().parent / '.pdf-cache')
ROUTES = frozenset(("/api/explorer", "/api/lots", "/api/revision", "/api/versions",
                    "/api/documents", "/api/page", "/api/pdf", "/api/annotations", "/api/block-overview"))
POLL_ROUTES = frozenset(("/api/revision", "/api/versions"))
SLOW_REQUEST_MS = 1000


def lot_id(lot):
    # Lot paths can contain names; use a stable, opaque reference in logs.
    return sha256(lot.encode("utf-8")).hexdigest()[:12]


def log_failure(request_id, route, exc):
    # Exception messages and filenames may contain source data. Keep the
    # exception class and stack locations, without messages or local values.
    frames = " > ".join(f"{Path(frame.filename).name}:{frame.lineno}:{frame.name}"
                        for frame in traceback.extract_tb(exc.__traceback__))
    logger.error("request_failed | request=%s | route=%s | error=%s | stack=%s",
                 request_id, route, type(exc).__name__, frames)

class PublicationChanged(RuntimeError):
    """The lot is being published; keep the last consistent view."""


class ArtifactUnavailable(LookupError):
    """The requested document or page is absent from the current revision."""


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
        started = perf_counter()
        root = Path(runs).resolve()
        self.lots = {}
        self._observed_revisions = {}
        self.locks = defaultdict(RLock)
        self.cache = DocumentCache()
        self.root = root
        self.refresh_lock = RLock()
        self.pdf_names = defaultdict(list)
        if pdf_root:
            for path in Path(pdf_root).resolve().rglob("*.pdf"):
                self.pdf_names[path.name.casefold()].append(path)
        self.refresh()
        logger.info("catalog_ready | lots=%d | indexed_pdfs=%d | duration_ms=%.1f",
                    len(self.lots), sum(map(len, self.pdf_names.values())),
                    (perf_counter() - started) * 1000)

    def refresh(self):
        root = self.root
        lots = {}
        # Index canonical documents even before Parse Documents has run.
        for parent, directories, _ in os.walk(root):
            base = Path(parent)
            if "documents" in directories and (base / "documents/docs").is_dir():
                lots[base.relative_to(root).as_posix()] = base
                if base.name == 'artifacts':
                    directories.clear()
                    continue
            directories[:] = [d for d in directories if not d.startswith(".") and
                              d not in {"documents", "generations", "node_modules", "docs",
                                        "review", "censimento", "Consegna-v2"}]
        self.lots = lots
        self.last_scan = perf_counter()

    def list_lots(self):
        # Avoid scanning the entire runs tree twice at startup. Concurrent readers
        # can use the previous complete snapshot while one request refreshes it.
        if perf_counter() - self.last_scan >= 30 and self.refresh_lock.acquire(blocking=False):
            try:
                if perf_counter() - self.last_scan >= 30:
                    self.refresh()
            finally:
                self.refresh_lock.release()
        return sorted(self.lots)

    def block_overview(self, block):
        lots = [lot for lot in self.list_lots() if lot.startswith(block+'/')]
        if not block or '/' in block or not lots:
            raise ArtifactUnavailable()
        rows = []
        with progress_operation('Explorer | riepilogo blocco', total=len(lots)) as progress:
            for lot in lots:
                progress.set_activity(f'lotto={lot_id(lot)} | verifica riepilogo')
                def read(version):
                    available, _, pending = self.explorer_generations(lot, version)
                    return lot_overview(self.lots[lot], available, pending)
                try:
                    row = self.consistent(lot, read)
                except (OSError, ValueError, KeyError, TypeError, RuntimeError) as exc:
                    logger.warning('block_overview_unavailable | lot=%s | error=%s',
                                   lot_id(lot), type(exc).__name__)
                    row = dict(status='unavailable', stage=None, counts=None, pending_periods=0)
                scope = lot.removesuffix('/artifacts')
                rows.append(dict(row, scope=scope, name=scope[len(block)+1:],
                                 workload=workload(row['counts'])))
                progress.advance()
            result = summarize_block(rows)
            progress.finish(status='success' if result['known_lots']==len(lots) else 'partial',
                            details=f"lotti={len(lots)} | disponibili={result['known_lots']} | sola lettura")
        return result

    def revision(self, lot):
        base = self.lots[lot]
        def pending():
            return pending_path(base).exists() or (base / ".publication/pending.json").exists()
        if pending():
            raise PublicationChanged()
        pointer = base / "parsed/run_manifest.json"
        before = file_version(pointer)
        paths = [base / path for path in ("documents/docs", "parsed/run_manifest.json", "parsed/sources",
                 "effective/run_manifest.json", "integration/history.json", AI_INPUT, REVIEWS,
                 "documents/excluded_documents.index.json", "documents/extract_documents_from_index.report.json")]
        paths.extend(index_path(base, stage) for stage in ('parsed', 'effective'))
        receipt = source_receipt(base, manifest(base, "parsed")) if before is not None else None
        sealed = receipt is not None and receipt.is_file()
        if sealed:
            paths.append(receipt)
        else:
            if (base / "events/.publication/pending.json").exists():
                raise PublicationChanged()
            paths.extend(base / path for path in ("events/pages.csv", "events/events.csv",
                         "events/page_evidence.jsonl", "events/" + MANIFEST_NAME))
        version = tuple(file_version(path) for path in paths)
        if pending() or file_version(pointer) != before or (not sealed and
                ((base / "events/.publication/pending.json").exists() or
                 (receipt is not None and receipt.is_file()))):
            raise PublicationChanged()
        return version

    def parser_version(self, lot, current=None, version=None):
        current = current or current_parser()
        base = self.lots[lot]
        info = self.semantic_generations(lot, version or self.revision(lot))
        if info["parsed"]:
            run = parser_manifest(base, info["parsed"])
            return {"current": current, "run": run,
                    "status": version_status(run, current, has_output=True)}
        if info["status"] == "stale":
            return {"current": current, "run": None, "status": "stale"}
        path = base / "events" / MANIFEST_NAME
        run = read_json(path) if path.is_file() else None
        return {"current": current, "run": run,
                "status": version_status(run, current, has_output=(base / "events/pages.csv").is_file())}

    def projection_directory(self, lot, version):
        base = self.lots[lot]
        info = self.semantic_generations(lot, version)
        if info["parsed"]:
            return generation(base, "parsed", info["parsed"])
        # Before the first semantic publication the diagnostic-only view is
        # still useful. Never mix a stale semantic generation with these files.
        return base / "events" if info["status"] == "not_published" else None

    def consistent(self, lot, read):
        # A revision identifies all artifacts in a lot, not just one CSV.
        # Retry only on the next client request if publication races a read.
        waiting = perf_counter()
        with self.locks[lot]:
            waited_ms = (perf_counter() - waiting) * 1000
            if waited_ms >= SLOW_REQUEST_MS:
                logger.warning("catalog_lock_wait | lot=%s | duration_ms=%.1f",
                               lot_id(lot), waited_ms)
            before = self.revision(lot)
            try:
                result = read(before)
            except (OSError, ValueError, KeyError):
                if self.revision(lot) != before:
                    raise PublicationChanged() from None
                raise
            if self.revision(lot) != before:
                raise PublicationChanged()
            previous = self._observed_revisions.get(lot)
            if previous is not None and previous != before:
                logger.info("artifact_revision_changed | lot=%s", lot_id(lot))
            self._observed_revisions[lot] = before
            return result

    def documents(self, lot):
        return self.consistent(lot, lambda version: self._documents(lot, version))

    @lru_cache(maxsize=8)
    def _documents(self, lot, version):
        started = perf_counter()
        base = self.lots[lot]
        docs = {}
        skipped = 0
        directory = self.projection_directory(lot, version)
        info = self.semantic_generations(lot, version)
        quality = {}
        if info['effective']:
            report = read_json(generation(base, 'effective', info['effective']) / 'merge_report.json')
            quality = report.get('quality_by_page', {})
        for row in csv_rows(directory / "pages.csv") if directory is not None else ():
            q = quality.get(row.get('page_ref'))
            if q:
                row.update(effective_state=q['effective_state'], state_origin=q['state_origin'],
                           state_conflict=q.get('state_conflict', False))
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
                skipped += 1
                continue
            docs[path.name] = dict(id=path.name, name=source.get("file_name") or path.name,
                employee=source.get("employee"),
                pages={n: {"quality_state": "NOT_PROCESSED", "review_required": "True"}
                       for n in range(1, count + 1)})
        logger.info("documents_loaded | lot=%s | documents=%d | pages=%d | duration_ms=%.1f",
                    lot_id(lot), len(docs), sum(len(d["pages"]) for d in docs.values()),
                    (perf_counter() - started) * 1000)
        if skipped:
            logger.warning("documents_skipped | lot=%s | count=%d", lot_id(lot), skipped)
        return docs

    def payload(self, lot, key, version=None):
        docs = self.documents(lot) if version is None else self._documents(lot, version)
        doc = docs.get(key)
        if doc is None:
            raise ArtifactUnavailable()
        path = self.lots[lot] / "documents/docs" / basename(key)
        return self.cache.layout(path), doc

    def pdf(self, lot, key, version=None):
        payload, _ = self.payload(lot, key, version)
        return self.local_pdf(payload)

    @staticmethod
    def local_pdf(payload):
        source = payload.get("source", {})
        path = Path(source.get("drive_path") or "")
        if source.get("local") and path.is_absolute() and path.is_file() and path.suffix.lower() == ".pdf":
            return path
        # Filename-only matches are never used.
        return None

    def remote_pdf(self, lot, key):
        payload, _ = self.payload(lot, key)
        return remote_pdf_cache.get(payload)

    @lru_cache(maxsize=4)
    def evidence(self, lot, version):
        started = perf_counter()
        info = self.semantic_generations(lot, version)
        path = self.lots[lot] / "events/page_evidence.jsonl"
        result = {}
        if info["status"] == "not_published" and path.is_file():
            with path.open(encoding="utf-8") as stream:
                for line in stream:
                    row = json.loads(line)
                    result[row["page_ref"]] = row
        logger.debug("evidence_cache_load | lot=%s | pages=%d | duration_ms=%.1f",
                     lot_id(lot), len(result), (perf_counter() - started) * 1000)
        return result

    @lru_cache(maxsize=4)
    def events(self, lot, version):
        started = perf_counter()
        result = defaultdict(list)
        directory = self.projection_directory(lot, version)
        for row in csv_rows(directory / "events.csv") if directory is not None else ():
            result[(basename(row.get("source_doc_json")), int(row["source_page_no"]))].append(row)
        logger.debug("events_cache_load | lot=%s | pages=%d | events=%d | duration_ms=%.1f",
                     lot_id(lot), len(result), sum(map(len, result.values())),
                     (perf_counter() - started) * 1000)
        return result

    @lru_cache(maxsize=8)
    def semantic_generations(self, lot, version):
        return available_generations(self.lots[lot])

    @lru_cache(maxsize=8)
    def explorer_generations(self, lot, version):
        root = self.lots[lot]
        info = self.semantic_generations(lot, version)
        history = history_entries(root)
        pending = []
        if info['effective'] is None and info['parsed'] and (root/'effective/run_manifest.json').is_file():
            previous = manifest(root, 'effective')
            pending = pending_entries(root, info['parsed'], previous, history)
            if pending:
                info = dict(info, effective=previous, status='pending_periods')
        return info, history, pending

    def index(self, lot, stage, ident, version):
        root = self.lots[lot]
        info = resolve(root, stage, ident, self.explorer_generations(lot, version)[0])
        return self._index(lot, stage, info['generation'], version)

    @lru_cache(maxsize=6)
    def _index(self, lot, stage, ident, version):
        root = self.lots[lot]
        info = resolve(root, stage, ident, self.explorer_generations(lot, version)[0])
        return ReviewIndex(root, stage, info)

    def explore(self, q, version):
        lot, stage = q['lot'], q.get('stage', 'effective')
        available, history, pending = self.explorer_generations(lot, version)
        if (stage == 'effective' and not q.get('generation')
                and available['effective'] is None
                and (self.lots[lot] / 'effective/run_manifest.json').is_file()):
            ident = manifest(self.lots[lot], stage)['generation']
            if re.fullmatch('[a-f0-9]{64}', ident):
                return {'stale_generation': ident}
        index = self.index(lot, stage, q.get('generation'), version)
        reviews = load_reviews(self.lots[lot]) if stage == 'effective' and 'files' not in index.info else None
        if 'page' not in q:
            result = index.query(q, reviews)
            result['pending_periods'] = len(pending)
            return result
        row = index.pages.get((q.get('doc'), int(q['page'])))
        if not row:
            raise ArtifactUnavailable()
        root = self.lots[lot]
        payload = self.cache.layout(root / 'documents/docs' / row['doc'])
        layout = next((p for p in payload.get('layout', {}).get('pages', [])
                       if int(p['page_no']) == row['page']), {})
        layers = index.layers(available)
        def reader(root, name, key, ref, info):
            page = self.cache.page(root, name, key, ref, info)
            return apply_page(page, reviews.get(ref)) if name == 'effective' and reviews is not None else page
        semantic = page_projection(root, row['key'], row['ref'], layout, layers,
                                   reader=reader, published_only=True)
        words = [dict(id=i, kind='words', label=w.get('text',''), bbox=box(w))
                 for i,w in enumerate(layout.get('words', []))]
        detail = index.detail(row, reviews)
        for name in ('parsed', 'effective'):
            if not semantic.get(name):
                continue
            current = reader(root, name, row['key'], row['ref'], layers[name])
            diagnostics = classify_gaps(current) if name == 'parsed' else None
            if name == 'effective':
                diagnostics, summary = diagnose(current, detail['decisions'], reviewed=reviews)
                semantic[name]['diagnostics'] = summary
            annotate(semantic[name]['items'], current['integration_context']['targets'], diagnostics)
        if stage == 'effective':
            coverage = page_coverage(current, detail['decisions'])
            detail['manual_period'] = period_status(current, history, coverage)
            detail['pending_periods'] = len(pending)
            detail['manual_period']['pending'] = any(i['page_ref'] == row['ref'] for i in pending)
            residual = {i['input_index']: dict(i, priority=observation_priority(i))
                        for i in coverage['unrecovered']}
            if row.get('operational_issues') is not None:
                selected = page_selection(current, classify_gaps(current, reviewed=reviews), reviews, coverage)
                # Extraction failures are selected from the document inventory,
                # not from semantic gaps. Keep them as unlocated page issues.
                technical = {i['kind']: i['count'] for i in row['operational_issues']
                             if i['kind'] == 'extraction_error'}
                page_issues = {k: v for k, v in selected['counts'].items()
                               if k not in ('critical', 'ai_not_recovered')}
                page_issues.update(technical)
                detail['delivery_selection'] = dict(gap_ids=selected['gap_ids'],
                    unrecovered=list(residual.values()), page_issues=page_issues,
                    page_priorities={k: page_issue_priority(k) for k in page_issues})
            def previous():
                item = index.pages.get((row['doc'], row['page']-1))
                if item and item['key'] == row['key']:
                    return self.cache.page(root, stage, item['key'], item['ref'], index.info)
            detail['continuation'] = continuation(current, detail['decisions'], previous)
            detail['decisions'] = [dict(d, priority=priority, priority_reason=reason)
                                   for d in detail['decisions']
                                   for priority, reason in [decision_priority(d, residual.get(d.get('input_index')))]]
        detail['comparison'] = compare_layers(semantic)
        if stage == 'effective':
            fid = current['page_record'].get('source_file_id')
            def document_total(name):
                info = layers.get(name)
                if not info or row['key'] not in info['document_hashes']:
                    return None
                document = self.cache.document(root, name, row['key'], info)
                return sum(e['type'] == 'event' and event_pairing_status(e) == 'READY'
                           for p in document['pages'] for e in p['entities']
                           if p['page_record'].get('source_file_id') == fid)
            selected = detail.get('delivery_selection')
            page_selected = (bool(selected['gap_ids'] or selected['unrecovered'] or selected['page_issues'])
                             if selected is not None else None)
            block = self.root / lot.split('/')[0]
            parsed_total, effective_total = document_total('parsed'), document_total('effective')
            detail['delivery_comparison'] = dict(parsed=parsed_total, effective=effective_total,
                page_selected=page_selected, deliveries=delivery_comparison(
                    block, root, fid, row['page'], parsed_total=parsed_total,
                    effective_total=effective_total, selected=page_selected))
        detail['historical'] = 'files' in index.info
        return dict(**detail, semantic=semantic, overlays=words,
                    width=layout.get('width'), height=layout.get('height'),
                    rotation_ccw=layout.get('rotation_ccw', 0),
                    source_sha256=payload.get('extraction', {}).get('source_sha256'),
                    source_link=payload.get('source', {}).get('file_link'))


    def page(self, lot, key, number):
        return self.consistent(lot, lambda version: self._page(lot, key, number, version))

    def _page(self, lot, key, number, version):
        payload, doc = self.payload(lot, key, version)
        if number not in doc["pages"]:
            raise ArtifactUnavailable()
        diagnostic = dict(doc["pages"][number])
        provenance = self.parser_version(lot, version=version)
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
        generations = self.semantic_generations(lot, version)
        parsed = generations["parsed"]
        document_id, page_ref = diagnostic.get("source_doc_json"), diagnostic.get("page_ref")
        if parsed and document_id in parsed["document_hashes"] and page_ref:
            trace = self.cache.page(self.lots[lot], "parsed", document_id, page_ref, parsed)["diagnostics"]
        else:
            trace = self.evidence(lot, version).get(page_ref, {})
        events = self.events(lot, version).get((key, number), [])
        overlays = []
        def add(kind, label, coords, detail, origin):
            if coords and len(coords) == 4 and coords[2] > coords[0] and coords[3] > coords[1]:
                overlays.append(dict(id=len(overlays), kind=kind, label=label,
                                     bbox=coords, detail=detail, origin=origin))
        extraction = payload.get('extraction', {})
        extraction_page = next((p for p in (extraction.get('pages') or [])
                                if str(p.get('page_no')) == str(number)), {})
        method = extraction_page.get('method')
        layout_origin = ('ocr' if method == 'ocr' else 'pdf_native'
                         if method in {'normal', 'vertical'} else 'unknown')
        words = page.get("words", [])
        lines = page.get("lines", [])
        by_word = {w.get("word_index"): w for w in words}
        by_line = {l.get("line_id"): l for l in lines}
        for item in words:
            add("words", item.get("text", ""), box(item), {**item, 'extraction_method': method,
                'provenance_scope': 'page'}, layout_origin)
        for item in lines:
            add("lines", item.get("text", ""), box(item), {**item, 'extraction_method': method,
                'provenance_scope': 'page'}, layout_origin)
        for table in page.get("tables", []):
            add("tables", "Tabella", box(table), table, layout_origin)
            for cell in table.get("cells", []):
                add("cells", cell.get("text", ""), box(cell), cell, layout_origin)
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
        semantic = page_projection(self.lots[lot], diagnostic.get("source_doc_json"), diagnostic.get("page_ref"),
                                   page, generations, reader=self.cache.page)
        return dict(width=page.get("width"), height=page.get("height"), diagnostic=diagnostic,
                    semantic=semantic, extraction_provenance={'origin': layout_origin, 'method': method,
                        'scope': 'page', 'metadata': extraction_page}, rotation_ccw=page.get("rotation_ccw", 0),
                    source_sha256=payload.get("extraction", {}).get("source_sha256"),
                    validation_metrics=(validation or {}).get("metrics"),
                    validation_issues=validation_issues, ambiguities=ambiguities,
                    validation_available=validation is not None,
                    parser_provenance=provenance,
                    row_dates=trace.get("row_dates"), page_date=period,
                    row_date_evidence=trace.get("row_date_evidence"),
                    trace_days=sorted({item["day"] for item in trace.get("parser_trace", [])
                                       if isinstance(item.get("day"), int)}),
                    unlocated_candidates=unlocated_candidates, overlays=overlays, events=events, unlocated=unlocated, pdf=bool(self.local_pdf(payload)),
                    pdf_remote=bool(remote_pdf_id(payload.get("source", {}))),
                    pdf_hash_available=bool(payload.get("extraction", {}).get("source_sha256")),
                    source_link=payload.get("source", {}).get("file_link"), trace_available=bool(trace),
                    tables_available=bool(page.get("tables")), inferred_tables_available=bool(trace.get("inferred_tables")))

def make_handler(catalog):
    annotations = AnnotationStore(Path(__file__).resolve().parent / "local-annotations.json")
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            # The standard HTTP logger includes raw URLs and query strings.
            pass

        def send_response(self, code, message=None):
            self._response_status = code
            super().send_response(code, message)

        def do_POST(self):
            route = urlparse(self.path).path
            if route not in {"/api/annotations", "/api/page-revisions", "/api/entity-revisions", "/api/merge", "/api/manual-gap-review", "/api/manual-period"}:
                self.send_error(404)
                return
            if self.headers.get("Origin") not in (None, "http://127.0.0.1:5173", "http://localhost:5173", "http://127.0.0.1:8765"):
                self.send_error(403)
                return
            try:
                if self.headers.get_content_type() != "application/json":
                    raise ValueError("JSON required")
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 1024 * 1024:
                    raise ValueError("Invalid size")
                payload = json.loads(self.rfile.read(size))
                if not isinstance(payload, dict):
                    raise ValueError('Invalid payload')
                if route == '/api/annotations':
                    result = annotations.add(payload)
                else:
                    root = catalog.lots[payload['lot']]
                    if route=='/api/merge':
                        with progress_operation(f"Inspector | applicazione modifiche | lotto={lot_id(payload['lot'])}") as progress:
                            info=merge_integrations(root)
                            progress.finish(details=f"pubblicata=1 | generazione={info['generation']}")
                        result={'published':True,'generation':info['generation']}
                    elif route=='/api/manual-gap-review':
                        with catalog.locks[payload['lot']]:
                            result = submit_review(root, document_id=payload['document_id'],
                                page_ref=payload['page_ref'], expected_generation=payload['generation'],
                                checked=payload['checked'])
                    elif route=='/api/manual-period':
                        with catalog.locks[payload['lot']]:
                            result = submit_period(root, document_id=payload['document_id'],
                                page_ref=payload['page_ref'], expected_generation=payload['generation'],
                                period=payload['period'])
                    elif route=='/api/entity-revisions':
                        result=submit_entity_revision(root,payload['request'])
                    else:
                        with progress_operation(f"Inspector | salvataggio stato pagina | lotto={lot_id(payload['lot'])}") as progress:
                            result = submit_page_revision(root, document_id=payload['document_id'],
                                page_ref=payload['page_ref'], expected_revision=payload['expected_revision'],
                                expected_history=payload['expected_history'], value=payload.get('value'),
                                reason=payload['reason'], reset=payload.get('reset', False))
                            progress.finish(details='decisione salvata | pubblicata=0 | merge differito')
                    if route != '/api/merge':
                        result = {**result, 'published': False, 'merge_required': True}
                data = json.dumps(result, ensure_ascii=False).encode("utf-8")
            except (ValueError, TypeError, KeyError, FileNotFoundError):
                self.send_error(409 if route in {'/api/page-revisions','/api/entity-revisions','/api/manual-gap-review','/api/manual-period'} else 400,
                                'Revision rejected; refresh Inspector' if route in {'/api/page-revisions','/api/entity-revisions','/api/manual-gap-review','/api/manual-period'} else 'Invalid annotation')
                return
            except RuntimeError:
                self.send_error(503, 'Artifact writer busy')
                return
            except OSError:
                self.send_error(500, "Storage unavailable")
                return
            self.send_response(201)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            started = perf_counter()
            self._response_status = None
            request_id = uuid4().hex[:12]
            route = "<unknown>"
            outcome = "ok"
            try:
                url = urlparse(self.path)
                route = url.path if url.path in ROUTES else "<unknown>"
                q = {k: v[0] for k, v in parse_qs(url.query).items()}
                with progress_operation(f"Inspector | GET {route} | request={request_id}", quiet=True) as progress:
                    self._dispatch(route, q)
                    if self._response_status is not None and self._response_status >= 400:
                        progress.finish(status="partial", details=f"HTTP {self._response_status}")
                if self._response_status == 404:
                    outcome = "not_found"
            except SourcePDFError as exc:
                outcome = "pdf_unavailable"
                logger.warning("pdf_unavailable | request=%s | reason=%s", request_id, exc.code)
                self._error_if_unsent(exc.status, exc.code)
            except PublicationChanged:
                outcome = "publishing"
                self._error_if_unsent(503, "Event publication in progress; retry shortly")
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                outcome = "client_disconnected"
                self.close_connection = True
            except (ArtifactUnavailable, FileNotFoundError) as exc:
                outcome = type(exc).__name__
                self._error_if_unsent(404, "Artifact unavailable")
            except Exception as exc:
                outcome = type(exc).__name__
                log_failure(request_id, route, exc)
                self._error_if_unsent(500, "Internal server error")
            finally:
                elapsed = (perf_counter() - started) * 1000
                status = self._response_status
                if outcome == "client_disconnected":
                    level = logging.DEBUG
                elif outcome not in ("ok", "not_found", "publishing", "ArtifactUnavailable", "FileNotFoundError") or (status is not None and status >= 500 and status != 503):
                    level = logging.ERROR
                elif elapsed >= SLOW_REQUEST_MS or status == 404:
                    level = logging.WARNING
                elif route in POLL_ROUTES:
                    level = logging.DEBUG
                else:
                    level = logging.INFO
                logger.log(level, "http_request | request=%s | method=GET | route=%s | status=%s | duration_ms=%.1f | outcome=%s",
                           request_id, route, status, elapsed, outcome)
                if route in ("/api/documents", "/api/page") and logger.isEnabledFor(logging.DEBUG):
                    logger.debug("cache_stats | request=%s | documents=%s | evidence=%s | events=%s",
                                 request_id, catalog._documents.cache_info(),
                                 catalog.evidence.cache_info(), catalog.events.cache_info())

        def _error_if_unsent(self, status, message):
            if self._response_status is not None:
                # A response has already started: never append a second one.
                self.close_connection = True
                return
            try:
                self.send_error(status, message)
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                self.close_connection = True

        def _dispatch(self, route, q):
            if route == "<unknown>":
                self.send_error(404)
                return
            if route in ("/api/explorer", "/api/revision", "/api/documents", "/api/page", "/api/pdf"):
                if q.get("lot") not in catalog.lots:
                    self.send_error(404, "Artifact unavailable")
                    return
            if route in ("/api/page", "/api/pdf") and not q.get("doc"):
                self.send_error(404, "Artifact unavailable")
                return
            if route == "/api/page":
                try:
                    number = int(q.get("page", ""))
                except ValueError:
                    self.send_error(404, "Artifact unavailable")
                    return
            if route == "/api/annotations":
                result = annotations.list()
            elif route == "/api/lots":
                result = catalog.list_lots()
            elif route == "/api/block-overview":
                result = catalog.block_overview(q.get("block", ""))
            elif route == "/api/explorer":
                try:
                    result = catalog.consistent(q["lot"], lambda version: catalog.explore(q, version))
                    if 'stale_generation' in result:
                        self.send_response(409)
                        self.send_header("X-Published-Generation", result["stale_generation"])
                        self.send_header("Cache-Control", "no-store")
                        self.send_header("Content-Length", "0")
                        self.end_headers()
                        return
                except (ValueError, KeyError):
                    self.send_error(409, "Invalid request or unavailable generation")
                    return
            elif route == "/api/revision":
                current = current_parser()
                result = catalog.consistent(q["lot"], lambda version: {
                    "revision": [version, current["code_fingerprint"], current["calendar_year"]],
                    "parser_provenance": catalog.parser_version(q["lot"], current, version)})
            elif route == "/api/versions":
                current = current_parser()
                result = {}
                for lot in catalog.lots:
                    try:
                        result[lot] = catalog.consistent(lot, lambda version: catalog.parser_version(lot, current, version))
                    except PublicationChanged:
                        result[lot] = {"status": "publishing"}
            elif route == "/api/documents":
                result = list(catalog.documents(q["lot"]).values())
            elif route in ("/api/page", "/api/pdf"):
                if route == "/api/page":
                    result = catalog.page(q["lot"], q["doc"], number)
                else:
                    payload, _ = catalog.consistent(q["lot"], lambda version:
                        catalog.payload(q["lot"], q["doc"], version))
                    path = catalog.local_pdf(payload)
                    if not path:
                        path = remote_pdf_cache.get(payload)
                    else:
                        expected = payload.get("extraction", {}).get("source_sha256")
                        if expected and file_digest(path) != expected:
                            raise SourcePDFError("source_pdf_hash_mismatch", 409)
                    with path.open("rb") as stream:
                        self.send_response(200)
                        self.send_header("Content-Type", "application/pdf")
                        self.send_header("Content-Length", str(path.stat().st_size))
                        self.end_headers()
                        while chunk := stream.read(1024 * 1024):
                            self.wfile.write(chunk)
                    return
            data = json.dumps(result, ensure_ascii=False).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(data)

    return Handler


def serve(catalog, port):
    with ThreadingHTTPServer(("127.0.0.1", port), make_handler(catalog)) as httpd:
        logger.info("server_started | host=127.0.0.1 | port=%d | parser=%s | level=%s",
                    httpd.server_port, PARSER_VERSION, logging.getLevelName(logger.getEffectiveLevel()))
        try:
            httpd.serve_forever()
        except KeyboardInterrupt:
            logger.info("server_stopped | reason=keyboard_interrupt")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--runs", default="runs")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--verbose", action="store_true", help="Enable debug logs, including refresh polling")
    args = parser.parse_args()
    setup_logging(args.verbose)
    with progress_operation("Inspector | scansione lotti") as progress:
        catalog = Catalog(args.runs)
        progress.finish(details=f"lotti={len(catalog.lots)}")
    serve(catalog, args.port)
