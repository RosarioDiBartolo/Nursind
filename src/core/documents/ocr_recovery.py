"""Resumable OCR-recovery evidence over verified Extract receipts; never edits Extract."""
from collections import Counter
from contextlib import closing
import json
from pathlib import Path
import sqlite3

from core.documents.checkpoint_runtime import resolve_document, STEP
from core.documents.ocr_recovery_policy import RECOVERY_REASONS, candidates, decision
from core.documents.ocr_recovery_reader import CellReader
from core.drive.io_json import load_json, write_json
from core.drive.scan.inventory import location
from core.pipeline.fingerprints import code_digest, fingerprint
from core.pipeline.progress import progress_operation
from core.pipeline.task_store import run_lease

SCHEMA = 'nursind.ocr_recovery.shadow.v1'
TOKEN_POOL_SCHEMA = 'nursind.ocr_recovery.tokens.v1'


def policy_identity():
    here = Path(__file__).parent
    from importlib.metadata import version, PackageNotFoundError
    packages = {}
    for pkg in ('rapidocr', 'PyMuPDF', 'Pillow', 'onnxruntime', 'onnxruntime-gpu'):
        try:
            packages[pkg] = version(pkg)
        except PackageNotFoundError:
            packages[pkg] = 'missing'
    return fingerprint([code_digest(here / name for name in ('ocr_recovery.py', 'ocr_recovery_policy.py',
                                              'ocr_recovery_reader.py', 'rapid_ocr.py')), packages])


def _receipts(root):
    path, lot = location(root)
    try:
        with closing(sqlite3.connect(path.resolve().as_uri()+'?mode=ro', uri=True)) as db:
            rows = db.execute('SELECT unit,state,result FROM checkpoint_units WHERE lot=? AND step=? ORDER BY unit',
                              (lot, STEP)).fetchall()
    except sqlite3.Error as exc:
        raise ValueError('Extract checkpoints unavailable') from exc
    inventory_complete = any(key == '@inventory' and state == 'completed' for key,state,_ in rows)
    documents = [(key,state,raw) for key,state,raw in rows if key != '@inventory']
    return (lot, {key: json.loads(raw)['result'] for key,state,raw in documents
                  if state == 'completed' and raw},
            sum(state not in ('completed','retired') for _,state,_ in documents), inventory_complete)


def _checkpoint(out, identity):
    path = out / 'pages' / (fingerprint(identity)+'.json')
    try:
        payload = load_json(str(path))
        checksum = payload.pop('checksum', None)
        if (checksum == fingerprint(payload) and payload['schema'] == SCHEMA
                and payload['identity'] == identity and payload['status'] == 'complete'):
            return path, payload
    except (OSError, KeyError, ValueError, TypeError):
        pass
    return path, None


def _token_pool(out, identity):
    # The source/layout/policy identity is immutable; selection bounds and
    # reason filters affect reporting only, not whether a token was read.
    base = {k:v for k,v in identity.items() if k not in ('max_cells', 'reason')}
    path = out/'tokens'/(fingerprint(base)+'.json')
    try:
        payload = load_json(str(path))
        checksum = payload.pop('checksum', None)
        if (checksum == fingerprint(payload) and payload['schema'] == TOKEN_POOL_SCHEMA
                and payload['identity'] == base and isinstance(payload['tokens'], dict)):
            return path, base, payload['tokens']
    except (OSError, KeyError, ValueError, TypeError):
        pass
    return path, base, {}


def _recover(page, layout, selected, reader, identity, max_cells, *, pool=None):
    records = []
    failed = False
    pool = pool if pool is not None else {}
    reused_cells = 0
    for candidate in selected[:max_cells]:
        token_id = fingerprint(candidate)
        if token_id in pool:
            records.append(pool[token_id])
            reused_cells += 1
            continue
        try:
            readings = reader(page, layout, candidate['bbox'])
            outcome = decision(candidate, readings)
        except ValueError as exc:
            readings, outcome = [], {'status': 'unresolved_geometry', 'error': type(exc).__name__}
        except Exception as exc:
            failed = True
            readings, outcome = [], {'status': 'failed', 'error': type(exc).__name__}
        record = dict(candidate, readings=readings, **outcome)
        records.append(record)
        if outcome['status'] != 'failed':
            pool[token_id] = record
    result = dict(schema=SCHEMA, identity=identity, status='failed' if failed else 'complete',
                  deferred=max(0, len(selected)-max_cells), reused_cells=reused_cells, results=records)
    return {**result, 'checksum': fingerprint(result)}


def _select_receipt(root, file_id, receipt, reason):
    base = (root/'documents').resolve()
    document = (base/receipt['doc_json']).resolve()
    if not document.is_relative_to(base):
        raise ValueError('unsafe_document_reference')
    payload = load_json(str(document))
    if payload['source']['file_id'] != file_id or payload['extraction']['source_sha256'] != receipt['source_sha256']:
        raise ValueError('receipt_source_mismatch')
    metadata = {p['page_no']:p for p in payload['extraction']['pages']}
    selected = [(layout, [c for c in candidates(layout) if reason is None or c['reason'] == reason])
                for layout in payload['layout']['pages']
                if metadata.get(layout['page_no'], {}).get('method') == 'ocr']
    return selected


def plan_lot(root, *, reason=None):
    """Count candidates from stored Extract receipts without opening PDFs or writing checkpoints."""
    root = Path(root).resolve()
    if reason is not None and reason not in RECOVERY_REASONS:
        raise ValueError('Unknown recovery reason')
    lot, receipts, pending, inventory_complete = _receipts(root)
    stats = Counter(dict(documents_completed=len(receipts), extract_pending=pending,
                         documents_scanned=0, ocr_pages=0, candidate_pages=0, candidate_tokens=0, failed_documents=0))
    reasons, priorities = Counter(), Counter()
    errors = []
    with progress_operation(f'OCR recovery plan | {lot}', total=len(receipts)) as progress:
        for file_id, receipt in receipts.items():
            try:
                selected = _select_receipt(root, file_id, receipt, reason)
                stats['ocr_pages'] += len(selected)
                for _, words in selected:
                    if words:
                        stats['candidate_pages'] += 1
                        stats['candidate_tokens'] += len(words)
                        reasons.update(w['reason'] for w in words)
                        priorities.update(str(w['priority']) for w in words)
            except (ValueError, KeyError, TypeError, OSError) as exc:
                stats['failed_documents'] += 1
                errors.append(dict(file_id=file_id,error=type(exc).__name__))
            finally:
                stats['documents_scanned'] += 1
                progress.advance()
        status = 'warning' if errors or pending or not inventory_complete else 'ok'
        progress.finish(status='partial' if status!='ok' else 'success', details=f'candidati={stats["candidate_tokens"]}')
    return dict(schema='nursind.ocr_recovery.plan.v1', lot=lot, shadow=True, reason=reason,
                extract_inventory_complete=inventory_complete, stats=dict(stats), reasons=dict(reasons),
                priorities=dict(priorities), status=status, errors=errors)


def recover_lot(root, *, limit=None, max_cells=32, reason=None, reader=None):
    """Use a separate checkpoint namespace, even when running next to Extract."""
    import pymupdf
    root = Path(root).resolve()
    if (limit is not None and limit < 1) or max_cells < 1:
        raise ValueError('Positive recovery bounds required')
    if reason is not None and reason not in RECOVERY_REASONS:
        raise ValueError('Unknown recovery reason')
    out = root / 'ocr_recovery'
    reader = reader if reader is not None else CellReader()
    stats = Counter(dict(documents_scanned=0, extract_pending=0, ocr_pages=0, candidate_pages=0, reused_pages=0,
                         new_pages=0, deferred_pages=0, failed_pages=0, deferred_cells=0, failed_documents=0,
                         reused_cells=0, new_cells=0))
    references = []
    errors = []
    policy = policy_identity()
    with progress_operation(f'OCR recovery shadow | {root}') as progress, run_lease(out/'recovery.lock'):
        lot, receipts, pending, inventory_complete = _receipts(root)
        stats['extract_pending'] = pending
        stats['documents_completed'] = len(receipts)
        progress.phase(f'OCR recovery shadow | {lot} | documenti verificabili', total=len(receipts))
        for file_id, receipt in receipts.items():
            try:
                selected = _select_receipt(root, file_id, receipt, reason)
                stats['ocr_pages'] += len(selected)
                selected = [(layout, words) for layout, words in selected if words]
                stats['candidate_pages'] += len(selected)
                if not selected:
                    continue
                pdf = None
                try:
                    for layout, words in selected:
                        identity = dict(lot=lot, file_id=file_id, document=receipt['doc_json'],
                                        source_digest=receipt['source_sha256'], page_no=layout['page_no'],
                                        layout_digest=fingerprint(layout), policy=policy, max_cells=max_cells, reason=reason)
                        path, cached = _checkpoint(out, identity)
                        if cached is not None:
                            stats['reused_pages'] += 1
                            result = cached
                            stats['reused_cells'] += len(result['results'])
                        elif limit is not None and stats['new_pages'] >= limit:
                            stats['deferred_pages'] += 1
                            continue
                        else:
                            if pdf is None:
                                verified = resolve_document(root, file_id)
                                if verified['source_sha256'] != receipt['source_sha256'] or verified['doc_json'] != receipt['doc_json']:
                                    raise ValueError('receipt_changed_during_recovery')
                                pdf = pymupdf.open(verified['pdf'])
                            progress.set_activity(f'lettura celle | nuove={stats["new_pages"]} riusate={stats["reused_pages"]}')
                            pool_path, pool_identity, pool = _token_pool(out, identity)
                            result = _recover(pdf[layout['page_no']-1], layout, words, reader, identity, max_cells, pool=pool)
                            pool_payload = dict(schema=TOKEN_POOL_SCHEMA, identity=pool_identity, tokens=pool)
                            pool_path.parent.mkdir(parents=True, exist_ok=True)
                            write_json(str(pool_path), {**pool_payload, 'checksum': fingerprint(pool_payload)})
                            stats['reused_cells'] += result['reused_cells']
                            stats['new_cells'] += len(result['results']) - result['reused_cells']
                            path.parent.mkdir(parents=True, exist_ok=True)
                            write_json(str(path), result)
                            stats['new_pages'] += 1
                        references.append(str(path.relative_to(out)))
                        stats['failed_pages'] += result['status'] != 'complete'
                        stats['deferred_cells'] += result['deferred']
                        stats.update(r['status'] for r in result['results'])
                finally:
                    if pdf is not None:
                        pdf.close()
            except Exception as exc:
                stats['failed_documents'] += 1
                errors.append(dict(file_id=file_id,error=type(exc).__name__))
            finally:
                stats['documents_scanned'] += 1
                progress.advance()
        report = dict(schema=SCHEMA, lot=lot, policy=policy, shadow=True, reason=reason, extract_inventory_complete=inventory_complete, stats=dict(stats),
                      status='warning' if stats['failed_documents'] or stats['failed_pages'] or stats['deferred_pages'] or stats['deferred_cells'] or pending or not inventory_complete else 'ok',
                      page_checkpoints=references, errors=errors)
        write_json(str(out/'report.json'), report)
        progress.finish(status='partial' if report['status'] != 'ok' else 'success',
                        details=f'contatori={dict(stats)} | report={out / "report.json"}')
    return {**report, 'report': str(out/'report.json')}
