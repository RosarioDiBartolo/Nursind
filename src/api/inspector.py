"""Explorer catalog and shared HTTP-independent operations."""
from __future__ import annotations
import csv
import json
import logging
import os
import re
import traceback
from hashlib import sha256
from time import perf_counter
from collections import defaultdict
from contextlib import nullcontext
from dataclasses import dataclass, field
from functools import lru_cache
from threading import RLock
from pathlib import Path

from core.workspace.store import Workspace, ManualDependencyError
import sqlite3
from core.pipeline.sqlite_lock import is_busy
from core.workspace.explorer import explore as explore_workspace, source_document
from core.workspace.semantic_geometry import thumbnail_payload, LAYOUT_SOURCES
from core.workspace.profile_settings import profile_from_query
from core.explorer.diagnostics import continuation
from core.explorer.page_comparison import compare_layers, delivery_comparison
from core.explorer.block_overview import summarize_block, workload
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
from core.pipeline.progress import progress_operation
from core.tools.inspector_annotations import AnnotationStore
from core.tools.inspector_pdf import RemotePDFCache, remote_pdf_id
from core.tools.inspector_thumbnail import (ThumbnailCache, THUMBNAIL_WIDTHS,
                                          THUMBNAIL_ORIENTATIONS, extraction_rotation)
from core.semantic.inspection import available_generations, page_projection
from core.integration.page_revisions import submit_page_revision
from core.integration.entity_revisions import submit_entity_revision
from core.integration.manual_period import period_status, submit_period, history_entries, pending_entries
from core.semantic.merge import merge_integrations
from core.semantic.manual_gap_review import REVIEWS, load_reviews, apply_page, submit_review
from core.semantic.publication import generation, manifest
from core.semantic.source import parser_manifest, pending_path, source_receipt
from core.events.extraction.versioning import MANIFEST_NAME, current_parser, version_status, page_parser_run
from api.analysis_history import AnalysisHistory, AnalysisHistoryError, ROUTES as ANALYSIS_ROUTES, assert_thumbnail_binding

logger = logging.getLogger(__name__)
ROUTES = frozenset(("/api/explorer", "/api/lots", "/api/blocks", "/api/revision", "/api/versions",
                    "/api/documents", "/api/page", "/api/pdf", "/api/thumbnail", "/api/page-search/identity", "/api/annotations", "/api/block-overview", "/api/workspace/status", "/api/workspace/pages", "/api/workspace/page", "/api/workspace/profiles", "/api/delivery/status"))
ROUTES = ROUTES | {"/api/workspace/page-reprocess", "/api/workspace/page-reprocess/review", "/api/workspace/page-reprocess/apply"}
ROUTES = ROUTES | {"/api/workspace/geometry-gaps/status"} | ANALYSIS_ROUTES
POLL_ROUTES = frozenset(("/api/revision", "/api/versions", "/api/workspace/page-reprocess", "/api/workspace/geometry-gaps/status", "/api/workspace/analysis/status"))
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

def delivery_block(catalog,name):
    if not isinstance(name,str) or not name or '/' in name or '\\' in name or name in ('.','..'):
        raise ValueError('Invalid block')
    block=(catalog.root/name).resolve(strict=True)
    if block.parent!=catalog.root or not any(lot.startswith(name+'/') for lot in catalog.list_lots()):
        raise ValueError('Unknown block')
    return block


class Catalog:
    def __init__(self, runs, pdf_root=None, *, fixture_roots=None):
        started = perf_counter()
        root = Path(runs).resolve()
        self.lots = {}
        self._observed_revisions = {}
        self.locks = defaultdict(RLock)
        self.cache = DocumentCache()
        self.root = root
        self.fixture_roots = fixture_roots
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
        from core.workspace.block_catalog import workspace_roots
        self.lots = workspace_roots(self.root) if self.fixture_roots is None else dict(self.fixture_roots)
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
                try:
                    ws=Workspace(self.root/'.workspace.sqlite')
                    status=ws.status(lot)
                    if status['managed'] and status.get('projection_current'):
                        from core.workspace.explorer import overview
                        row=overview(ws,lot,self.lots[lot])
                    else:
                        row=dict(status='refresh_required' if status['managed'] else 'not_imported',
                                 stage=None,counts=None,pending_periods=0)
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
        parsed_info = manifest(base, "parsed") if before is not None else None
        # Scoped SQLite generations have no legacy filesystem generation or
        # parser CSV receipt. The pointer and DB-backed manifest are the
        # authoritative revision; parser_version validates them separately.
        scoped = bool(parsed_info and parsed_info.get("storage") == "sqlite" and parsed_info.get("scoped_parser"))
        receipt = source_receipt(base, parsed_info) if parsed_info is not None and not scoped else None
        sealed = scoped or (receipt is not None and receipt.is_file())
        if receipt is not None and sealed:
            paths.append(receipt)
        elif not scoped:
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
            if scope := info["parsed"].get("scoped_parser"):
                return {"current": current, "run": run, "status": "mixed",
                        "scoped_documents": len(scope["documents"])}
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
                pages={n: {"quality_state": "BLOCKED", "documentary_state": "NOT_PROCESSED", "review_required": "False"}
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

    def local_pdf(self, payload):
        from core.documents.pdf_sources import PDFSources
        expected=payload.get('extraction',{}).get('source_sha256')
        if not expected:
            return None
        try:
            return PDFSources(self.root/'sources').resolve(expected)
        except (OSError,ValueError):
            return None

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
        if diagnostic.get("documentary_state") == "NOT_PROCESSED" or diagnostic.get("quality_state") == "NOT_PROCESSED":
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


# The API calls these operations; the canonical pipeline remains the
# only implementation of review, merge, validation and publication.
@dataclass
class Reply:
    status: int = 200
    body: object = None
    headers: dict = field(default_factory=dict)
    pdf: Path | None = None
    image: bytes | None = None
    archive: Path | None = None
    cleanup: object = None


POST_ROUTES = frozenset(("/api/annotations", "/api/page-revisions",
    "/api/entity-revisions", "/api/merge", "/api/manual-gap-review", "/api/manual-period", "/api/workspace/period", "/api/workspace/source", "/api/workspace/manual-source", "/api/workspace/review", "/api/workspace/page-state", "/api/workspace/page-state/bulk", "/api/workspace/search-collection", "/api/workspace/selection-edit/preview", "/api/workspace/selection-edit/apply", "/api/workspace/review-preview", "/api/workspace/review-prepare", "/api/workspace/profile", "/api/workspace/event", "/api/workspace/row-date", "/api/workspace/delivery", "/api/workspace/counts", "/api/delivery/generate"))
REVISION_ROUTES = POST_ROUTES - {"/api/annotations", "/api/merge", "/api/workspace/search-collection"}
POST_ROUTES = POST_ROUTES | {"/api/workspace/observation", "/api/workspace/gap-confirmation", "/api/workspace/missing-row"}
REVISION_ROUTES = REVISION_ROUTES | {"/api/workspace/observation", "/api/workspace/gap-confirmation", "/api/workspace/missing-row"}
POST_ROUTES = POST_ROUTES | {"/api/workspace/page-reprocess", "/api/workspace/page-reprocess/cancel", "/api/workspace/page-reprocess/review/approve", "/api/workspace/page-reprocess/apply", "/api/workspace/geometry-gaps/refresh"}


def error_reply(status, message):
    return Reply(status, {"detail": message})


def workspace_page_response(result):
    """Keep the source view small; omit OCR/layout contexts from HTTP responses."""
    from core.integration.revision_values import event_attributes
    from core.semantic.page_calendar import page_calendar
    page = result['page']
    def events_for(page):
        return [dict(id=e['id'], **{k:v for k,v in event_attributes(e).items() if k!='position'},
                   status=event_pairing_status(e),origin=e['provenance']['origin'],
                   attributes=e.get('attribute_provenance',{}),evidence=e.get('ai_evidence'),
                   derived_from_period=e.get('derived_from_period'),
                   documentary_evidence=e.get('documentary_evidence')) for e in page['entities'] if e['type']=='event']
    return {**{k:v for k,v in result.items() if k not in ('page','parsed')}, 'events':events_for(page),
            'parsed':dict(events=events_for(result['parsed']),gaps=result['parsed']['gaps']),
            'gaps':page['gaps'],'calendar':page_calendar(page),
            'manual_classification':page['quality'].get('manual_classification'),
            'page':dict(ref=page['page_ref'],number=page['page_record']['page_no'],
                        document=page['page_record']['source_doc_json'])}


class InspectorService:
    def __init__(self, catalog, state_dir):
        self.catalog = catalog
        self.workspace = Workspace(catalog.root / '.workspace.sqlite')
        from core.workspace.geometry_cache_refresh import GeometryRefreshController
        self.geometry_refresh=GeometryRefreshController(self.workspace.path)
        self.analysis_history=AnalysisHistory(self.workspace.path)
        state_dir = Path(state_dir)
        state_dir.mkdir(parents=True, exist_ok=True)
        self.annotations = AnnotationStore(state_dir / "local-annotations.json")
        self.pdf_cache = RemotePDFCache(catalog.root / "sources", legacy_root=state_dir / ".pdf-cache")
        from core.workspace.search_collections import SearchCollections
        self.search_collections = SearchCollections()
        from core.workspace.profile_preview_cache import ProfilePreviewCache
        self.profile_previews=ProfilePreviewCache(state_dir / ".profile-previews")
        self.thumbnails = ThumbnailCache(state_dir / ".thumbnail-cache")
        from core.workspace.page_reprocess import PageReprocessJobs
        self.page_reprocess = PageReprocessJobs(self.workspace, catalog, state_dir / ".page-reprocess")
        from core.workspace.page_reprocess_apply import PageReprocessApplies
        self.page_reprocess_applies = PageReprocessApplies(self.page_reprocess)

    def get(self, route, q):
        catalog = self.catalog
        if route not in ROUTES:
            return error_reply(404, "Unknown route")
        if route in ANALYSIS_ROUTES:
            try:return Reply(body=self.analysis_history.get(route,q))
            except AnalysisHistoryError as exc:return error_reply(exc.status,exc.code)
        if route == '/api/workspace/geometry-gaps/status':
            return Reply(body=self.geometry_refresh.status())
        if route == '/api/workspace/page-reprocess/apply':
            try:
                return Reply(body=self.page_reprocess_applies.get(q.get('job_id'),q.get('receipt_id')))
            except (KeyError,ValueError,OSError):
                return error_reply(404,'Unknown apply job')
        if route == '/api/workspace/page-reprocess/review':
            from core.workspace.page_reprocess_review import build_review
            try:
                return Reply(body=build_review(self.page_reprocess,q.get('job_id')))
            except (KeyError,ValueError,OSError):
                return error_reply(409,'Review candidate unavailable or stale; rerun preview')
        if route == '/api/workspace/page-reprocess':
            try:
                return Reply(body=self.page_reprocess.get(q.get('job_id')))
            except (KeyError, ValueError):
                return error_reply(404, 'Unknown reprocess job')
        if route == '/api/explorer' and (q.get('collection')=='1' or q.get('group_by')=='cluster' or q.get('cluster_id')) and not q.get('page'):
            from core.workspace.cluster_query import cluster_query, membership_path
            try:
                block=q.get('block') or str(q.get('lot','')).split('/')[0]
                from core.workspace.block_catalog import read_blocks
                visible=read_blocks(self.workspace.path)['blocks']
                selected=next((item for item in visible if item['scope']==block),None)
                if selected is None: raise ValueError('Collection block unavailable')
                lots=[item['workspace_lot'] for item in selected['lots'] if item['managed'] and (not q.get('lot') or item['workspace_lot']==q['lot'])]
                with self.workspace.transaction() as db:
                    lots=[lot for lot in lots if db.execute('SELECT 1 FROM lots WHERE id=?',(lot,)).fetchone()]
                    revision=self.workspace._revision(db)
                    search=None
                    if q.get('search_id'):
                        from core.workspace.search_collections import verify_search
                        search=self.search_collections.read(q['search_id'],block)
                        verified=verify_search(db,search,revision)
                        self.search_collections.cache_verified(search['id'],revision,verified['valid'],verified['stale'],verified['missing'])
                        search=dict(search,verified=verified)
                    from core.workspace.composition import Profile
                    profile=profile_from_query(q) if q.get('stage','effective')=='effective' else Profile()
                    preview=self.profile_previews.attach(self.workspace,db,lots,revision,profile)
                    if preview and preview['status']=='pending':return Reply(status=202,body={'preview_status':'pending',**preview})
                    if preview and preview['status']=='failed':return error_reply(409,'Profile preview unavailable')
                    result=cluster_query(db,lots,q,revision,membership_path(),block,search=search,preview=preview)
                return Reply(body=result)
            except (ValueError,TypeError,KeyError,OSError):
                return error_reply(409,'Cluster scope or membership changed; refresh')
        if route in ("/api/explorer", "/api/revision", "/api/documents", "/api/page", "/api/pdf", "/api/thumbnail"):
            if q.get("lot") not in catalog.lots:
                return error_reply(404, "Artifact unavailable")
        if route in ("/api/page", "/api/pdf", "/api/thumbnail") and not q.get("doc"):
            return error_reply(404, "Artifact unavailable")
        if route == "/api/page-search/identity":
            if q.get('lot') not in catalog.lots:
                return error_reply(404,'Workspace resource unavailable')
            from core.workspace.page_search import page_identity
            try:
                with self.workspace.transaction() as db:
                    result = page_identity(db, q['lot'], q['ref'])
                    result['workspace_revision'] = self.workspace._revision(db)
                return Reply(body=result)
            except (KeyError, FileNotFoundError):
                return error_reply(404,'Workspace resource unavailable')
        if route == "/api/page":
            try:
                number = int(q.get("page", ""))
            except ValueError:
                return error_reply(404, "Artifact unavailable")
        if route == '/api/delivery/status':
            try:
                from core.workspace.delivery_cli import select_groups, status_group
                from core.workspace.delivery_drive import config, folder_url
                block=delivery_block(catalog,q.get('block'))
                groups=select_groups(catalog.root,block,q.get('lot'))
                return Reply(body=dict(block_drive_url=folder_url(config(block).get('drive_folder_id')),
                    groups=[status_group(self.workspace,catalog.root,block,g) for g in groups]))
            except (OSError,ValueError,TypeError,KeyError,RuntimeError):
                return error_reply(409,'Delivery inventory unavailable')
        if route.startswith('/api/workspace/'):
            lot = q.get('lot')
            if lot not in catalog.lots:
                return error_reply(404,'Unknown lot')
            try:
                if route == '/api/workspace/status':
                    result = self.workspace.status(lot)
                elif not self.workspace.has_lot(lot):
                    return error_reply(404,'Workspace lot not imported')
                elif route == '/api/workspace/profiles':
                    result = self.workspace.profiles(lot)
                elif route == '/api/workspace/pages':
                    result = self.workspace.pages(lot,employee=q.get('employee',''),name=q.get('name',''),
                        missing_period=q.get('missing_period')=='1',open_only=q.get('open_only')=='1',
                        offset=q.get('offset',0),limit=q.get('limit',50),stage=q.get('stage','effective'),group_by=q.get('group_by','none'))
                else:
                    profile = profile_from_query(q)
                    result = workspace_page_response(self.workspace.page(lot,q['ref'],profile))
                return Reply(body=result)
            except (KeyError,FileNotFoundError):
                return error_reply(404,'Workspace resource unavailable')
            except (ValueError,TypeError):
                return error_reply(409,'Workspace request rejected; refresh projection if necessary')
        if route == "/api/annotations":
            result = self.annotations.list()
        elif route == "/api/lots":
            result = catalog.list_lots()
        elif route == "/api/blocks":
            from core.workspace.block_catalog import read_blocks
            result = read_blocks(self.workspace.path)
        elif route == "/api/block-overview":
            result = catalog.block_overview(q.get("block", ""))
        elif route == "/api/explorer":
            try:
                monitor = (progress_operation(f'Explorer | query gruppi | lotto={lot_id(q["lot"])}')
                           if q.get('group_by') else nullcontext())
                with monitor as progress:
                    workspace = self.workspace.has_lot(q["lot"])
                    if workspace:
                        result = explore_workspace(self.workspace,catalog,q,box)
                    else:
                        result = catalog.consistent(q["lot"], lambda version: catalog.explore(q, version))
                    if progress:
                        progress.finish(
                            status='failed' if 'stale_generation' in result else 'success',
                            details=f'{result.get("total", 0)} pagine | {result.get("group_total", 0)} gruppi')
                if workspace:
                    return Reply(body=result)
                if "stale_generation" in result:
                    return Reply(409, headers={"X-Published-Generation": result["stale_generation"]})
            except (ValueError, KeyError):
                return error_reply(409, "Invalid request or unavailable generation")
        elif route == "/api/revision":
            current = current_parser()
            result = catalog.consistent(q["lot"], lambda version: {
                "revision": [version, current["code_fingerprint"], current["calendar_year"]],
                "parser_provenance": catalog.parser_version(q["lot"], current, version)})
        elif route == "/api/versions":
            current = current_parser()
            result = {}
            for lot in list(catalog.lots):
                try:
                    result[lot] = catalog.consistent(lot, lambda version: catalog.parser_version(lot, current, version))
                except PublicationChanged:
                    result[lot] = {"status": "publishing"}
        elif route == "/api/documents":
            result = list(catalog.documents(q["lot"]).values())
        elif route == "/api/page":
            result = catalog.page(q["lot"], q["doc"], number)
        elif route == "/api/thumbnail":
            try:
                number, width = int(q.get("page","")), int(q.get("width","320"))
                if number < 1 or width not in THUMBNAIL_WIDTHS:
                    raise ValueError()
            except ValueError:
                return error_reply(400,"Invalid thumbnail dimensions")
            orientation=q.get('orientation','ocr')
            layout_source=q.get('layout_source','semantic')
            if layout_source not in LAYOUT_SOURCES:
                return error_reply(400,'Invalid layout source')
            if orientation not in THUMBNAIL_ORIENTATIONS:
                return error_reply(400,'Invalid thumbnail orientation')
            lot = q['lot']
            if self.workspace.has_lot(lot):
                try:
                    payload = source_document(self.workspace, catalog, lot, q['doc'])
                    payload, _ = thumbnail_payload(self.workspace,lot,q['doc'],number,payload,layout_source,orientation)
                except (KeyError, FileNotFoundError):
                    raise ArtifactUnavailable() from None
            else:
                payload, _ = catalog.consistent(lot, lambda version:
                    catalog.payload(lot, q['doc'], version))
            try:assert_thumbnail_binding(payload,q,layout_source,orientation)
            except AnalysisHistoryError as exc:return error_reply(exc.status,exc.code)
            path = self.pdf_cache.get(payload)
            rotation=extraction_rotation(payload,number)
            return Reply(image=self.thumbnails.get(payload,path,None,number,width,orientation),
                         headers={'X-OCR-Rotation-CCW':str(rotation) if rotation is not None else 'unknown'})
        elif route == "/api/pdf":
            lot = q['lot']
            with progress_operation(f'Explorer | PDF | lotto={lot_id(lot)}', total=1) as progress:
                progress.set_activity('risoluzione sorgente')
                if self.workspace.has_lot(lot):
                    try:
                        payload = source_document(self.workspace, catalog, lot, q['doc'])
                    except (KeyError, FileNotFoundError):
                        raise ArtifactUnavailable() from None
                else:
                    payload, _ = catalog.consistent(lot, lambda version:
                        catalog.payload(lot, q['doc'], version))
                expected = q.get('expected_source_sha256')
                if expected and expected != payload.get('extraction', {}).get('source_sha256'):
                    return error_reply(409, 'source_pdf_hash_mismatch')
                progress.set_activity('lettura e verifica PDF originale')
                path = self.pdf_cache.get(payload)
                progress.advance()
                progress.finish(details='PDF disponibile | impronta=' +
                                ('verificata' if payload.get('extraction', {}).get('source_sha256') else 'non disponibile'))
            return Reply(pdf=path)
        return Reply(body=result)

    def post(self, route, payload):
        if route not in POST_ROUTES:
            return error_reply(404, "Unknown route")
        try:
            if not isinstance(payload, dict):
                raise ValueError("Invalid payload")
            def geometry_selection(value):
                if not isinstance(value,dict):return False
                return (value.get('geometry_gap') in (True,1,'1') or ':geometry:' in str(value.get('generation',''))
                        or any(geometry_selection(value.get(key)) for key in ('filters','selection','query')))
            if geometry_selection(payload):
                return error_reply(409,'Geometry candidate selection is diagnostic-only; explicit page review required')
            catalog = self.catalog
            if route == '/api/workspace/geometry-gaps/refresh':
                from core.workspace.geometry_cache_refresh import RefreshError
                if set(payload)!={'expected_revision'} or type(payload['expected_revision']) is not int:
                    return error_reply(400,'Expected workspace revision required')
                try:
                    return Reply(202,self.geometry_refresh.request(payload['expected_revision']))
                except RefreshError as exc:
                    return error_reply(409,str(exc))
            if route == '/api/workspace/page-reprocess/apply':
                try:
                    return Reply(202,self.page_reprocess_applies.start(payload))
                except (KeyError,ValueError,OSError):
                    return error_reply(409,'Apply receipt missing, stale or not eligible')
            if route == '/api/workspace/page-reprocess/review/approve':
                from core.workspace.page_reprocess_review import seal_manual_review
                try:
                    return Reply(201,seal_manual_review(self.page_reprocess,payload))
                except (KeyError,ValueError,OSError):
                    return error_reply(409,'Review incomplete, stale or ineligible')
            if route == '/api/workspace/page-reprocess':
                try:
                    if 'attendance_preview' in payload:
                        from core.workspace.attendance_review import stage_review
                        return Reply(202,stage_review(self.page_reprocess,payload))
                    return Reply(202,self.page_reprocess.start(payload))
                except (KeyError, ValueError, OSError):
                    return error_reply(409,'Page reprocess unavailable or stale; refresh')
            if route == '/api/workspace/page-reprocess/cancel':
                if set(payload) != {'job_id'}:
                    return error_reply(400,'Invalid job cancellation')
                try:
                    return Reply(body=self.page_reprocess.cancel(payload['job_id']))
                except (KeyError, ValueError):
                    return error_reply(404,'Unknown reprocess job')
            if route=='/api/workspace/search-collection':
                action=payload.get('action')
                if action=='start':
                    from core.workspace.block_catalog import read_blocks
                    block=next((b for b in read_blocks(self.workspace.path)['blocks'] if b['scope']==payload.get('block')),None)
                    if block is None:raise ValueError('Search block unavailable')
                    return Reply(201,self.search_collections.start(payload,[l['workspace_lot'] for l in block['lots'] if l['managed']]))
                if action=='append':return Reply(body=self.search_collections.append(payload.get('id'),payload.get('rows')))
                if action=='finish':return Reply(body=self.search_collections.finish(payload.get('id')))
                raise ValueError('Invalid search collection operation')
            if route in ('/api/workspace/selection-edit/preview','/api/workspace/selection-edit/apply'):
                from core.workspace.selection_edits import edit_selection, edit_selection_pages, canonical_pages, SelectionRejected
                applying=route.endswith('/apply');kwargs=dict(expected=payload.get('revision'),preview_id=payload.get('preview_id'),apply=applying)
                try:
                    if 'pages' in payload:
                        if 'lot' in payload or 'refs' in payload:raise ValueError('Ambiguous selection contract')
                        pairs=canonical_pages(payload['pages'])
                        if any(lot not in catalog.lots for lot,_ in pairs):raise ValueError('Unknown lot in selection')
                        result=edit_selection_pages(self.workspace,payload['pages'],payload['actions'],**kwargs)
                    else:
                        lot=payload['lot']
                        if lot not in catalog.lots:raise ValueError('Unknown lot')
                        result=edit_selection(self.workspace,lot,payload['refs'],payload['actions'],**kwargs)
                except SelectionRejected as exc:
                    return Reply(409,dict(detail='selection_rejected',lot=exc.lot,ref=exc.ref,reason=exc.reason))
                return Reply(201 if applying else 200,result)
            if route == '/api/delivery/generate':
                from core.workspace.delivery_cli import select_groups, execute
                block=delivery_block(catalog,payload.get('block'))
                lot=payload.get('lot')
                if lot is not None and lot not in catalog.lots:
                    raise ValueError('Unknown lot')
                groups=select_groups(catalog.root,block,lot)
                # Reviewers may build local reports; Drive publication is CLI-only.
                return Reply(201,execute(self.workspace,catalog.root,block,groups,'generate',workers=min(4,os.cpu_count() or 1)))
            if route == "/api/annotations":
                result = self.annotations.add(payload)
            else:
                lot = payload['lot']
                root = catalog.lots[lot]
                if route.startswith('/api/workspace/'):
                    if not self.workspace.has_lot(lot) or type(payload.get('revision')) is not int:
                        return error_reply(409,'Workspace not imported or revision missing')
                    if route == '/api/workspace/period':
                        result = self.workspace.set_period(lot,payload['ref'],payload['period'],expected=payload['revision'])
                    elif route in ('/api/workspace/review-preview','/api/workspace/review-prepare'):
                        from core.integration.workspace_review import preview_review
                        refs = payload.get('refs')
                        if (not isinstance(refs,list) or not 1<=len(refs)<=100
                                or any(not isinstance(ref,str) or not ref for ref in refs)
                                or len(set(refs))!=len(refs)):
                            raise ValueError('Invalid page selection')
                        if route.endswith('review-preview'):
                            return Reply(body=preview_review(self.workspace,[lot],expected=payload['revision'],refs=refs))
                        from tempfile import TemporaryDirectory
                        from core.integration.review_package import prepare_package
                        staging = TemporaryDirectory(prefix='nursind-review-')
                        archive = Path(staging.name) / 'review.zip'
                        try:
                            prepare_package(catalog.root,archive,lot=lot.removesuffix('/artifacts'),
                                            expected=payload['revision'],refs=refs)
                        except BaseException:
                            staging.cleanup()
                            raise
                        return Reply(archive=archive,cleanup=staging)
                    elif route == '/api/workspace/page-state/bulk':
                        return Reply(201,self.workspace.set_page_states(lot,payload['refs'],payload['state'],payload.get('reason',''),expected=payload['revision']))
                    elif route == '/api/workspace/page-state':
                        result = self.workspace.set_page_state(lot,payload['ref'],payload['state'],payload.get('reason',''),expected=payload['revision'])
                    elif route == '/api/workspace/manual-source':
                        action=payload.get('action')
                        if action=='delete':
                            if not isinstance(payload.get('source_id'),str) or not payload['source_id']:
                                raise ValueError('Source ID required')
                            result=self.workspace.delete_manual_sources(lot,payload['ref'],payload['source_id'],expected=payload['revision'])
                        elif action=='reset':
                            result=self.workspace.delete_manual_sources(lot,payload['ref'],expected=payload['revision'])
                        elif action=='edit':
                            result=self.workspace.edit_manual_source(lot,payload['ref'],payload['source_id'],payload['changes'],expected=payload['revision'])
                        else:
                            raise ValueError('Unknown manual source action')
                    elif route == '/api/workspace/review':
                        result = self.workspace.set_review(lot,payload['ref'],payload['checked'],expected=payload['revision'])
                    elif route in ('/api/workspace/delivery','/api/workspace/counts'):
                        from core.workspace.delivery import build_lot
                        return Reply(201,build_lot(self.workspace,lot,catalog.root,expected=payload['revision'],
                            publish=route.endswith('/delivery')))
                    elif route == '/api/workspace/event':
                        result = self.workspace.edit_event(lot,payload['ref'],payload['action'],payload.get('changes'),
                            payload.get('target_id'),payload.get('reason',''),expected=payload['revision'],gap_id=payload.get('gap_id'))
                    elif route == '/api/workspace/observation':
                        result = self.workspace.edit_observation(lot,payload['ref'],payload['observation_id'],payload['action'],
                            payload.get('changes'),payload.get('reason',''),expected=payload['revision'])
                    elif route == '/api/workspace/gap-confirmation':
                        result = self.workspace.confirm_gap(lot,payload['ref'],payload['gap_id'],payload.get('reason',''),expected=payload['revision'])
                    elif route == '/api/workspace/missing-row':
                        result = self.workspace.resolve_missing_row(lot,payload['ref'],payload['gap_id'],payload['action'],
                            payload.get('date'),payload.get('events'),payload.get('reason',''),payload.get('bbox'),expected=payload['revision'])
                    elif route == '/api/workspace/row-date':
                        if payload.get('target_id'):
                            result = self.workspace.correct_row_date(lot,payload['ref'],payload['target_id'],payload['date'],payload.get('reason',''),expected=payload['revision'],gap_id=payload.get('gap_id'))
                        else:
                            result = self.workspace.set_row_date(lot,payload['ref'],payload['target'],payload['date'],expected=payload['revision'])
                    elif route == '/api/workspace/profile':
                        return Reply(201,self.workspace.save_profile(lot,payload['name'],payload['profile'],expected=payload['revision']))
                    else:
                        result = self.workspace.set_active(lot,payload['source_id'],payload['active'],
                            expected=payload['revision'],replace=payload.get('replace',False))
                    return Reply(201,workspace_page_response(result))
                if self.workspace.has_lot(lot):
                    return error_reply(409,'Lot is managed by Workspace; use Workspace operations')
                with catalog.locks[lot]:
                    if route == "/api/merge":
                        with progress_operation(f"Inspector | applicazione modifiche | lotto={lot_id(payload['lot'])}") as progress:
                            info = merge_integrations(root)
                            progress.finish(details=f"pubblicata=1 | generazione={info['generation']}")
                        result = {"published": True, "generation": info["generation"]}
                    elif route == "/api/manual-gap-review":
                        result = submit_review(root, document_id=payload["document_id"],
                            page_ref=payload["page_ref"], expected_generation=payload["generation"],
                            checked=payload["checked"])
                    elif route == "/api/manual-period":
                        result = submit_period(root, document_id=payload["document_id"],
                            page_ref=payload["page_ref"], expected_generation=payload["generation"],
                            period=payload["period"])
                    elif route == "/api/entity-revisions":
                        result = submit_entity_revision(root, payload["request"])
                    else:
                        with progress_operation(f"Inspector | salvataggio stato pagina | lotto={lot_id(payload['lot'])}") as progress:
                            result = submit_page_revision(root, document_id=payload["document_id"],
                                page_ref=payload["page_ref"], expected_revision=payload["expected_revision"],
                                expected_history=payload["expected_history"], value=payload.get("value"),
                                reason=payload["reason"], reset=payload.get("reset", False))
                            progress.finish(details="decisione salvata | pubblicata=0 | merge differito")
                    if route != "/api/merge":
                        result = {**result, "published": False, "merge_required": True}
            return Reply(201, result)
        except ManualDependencyError as exc:
            return Reply(409, {'detail':'manual_dependencies','dependencies':exc.identities})
        except (ValueError, TypeError, KeyError, FileNotFoundError):
            if route in REVISION_ROUTES:
                return error_reply(409, "Revision rejected; refresh Inspector")
            return error_reply(400, "Invalid annotation")
        except sqlite3.OperationalError as exc:
            if is_busy(exc):
                return error_reply(503, 'Workspace occupato; verifica lo stato prima di riprovare.')
            raise
        except RuntimeError:
            return error_reply(503, "Artifact writer busy")
        except OSError:
            return error_reply(500, "Storage unavailable")
