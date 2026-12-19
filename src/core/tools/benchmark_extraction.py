"""Run frozen PDFs with the production page-range worker in one shared CPU pool."""
from collections import deque
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic
import logging

from core.documents.ocr_profile import capture_profiles
from core.documents.task_workers import extract_range, inspect_pdf
from core.drive.io_json import load_json, write_json
from core.drive.logging_utils import setup_logging
from core.pipeline.completion import completed_with_progress
from core.pipeline.progress import compact_progress, progress_operation
from core.tools.benchmark_dataset import ERRORS
from core.tools.benchmark_scope import scoped_payload, selected_ranges
from core.tools.benchmark_storage import checked

logger = logging.getLogger(__name__)


def _profiled_range(pdf, first, last, directory, options, document_id=None):
    start = monotonic()
    with capture_profiles(document_id) as profiles, compact_progress():
        result = extract_range(str(pdf), first, last, str(directory), options, .72, .08)
    return {'profiles': profiles, 'elapsed_seconds': monotonic() - start,
            'worker_pid': result['worker_pid'], 'page_errors': len(result['page_errors']),
            'pages_executed': result['pages_executed']}


def _publish_extracted(doc, state, folder):
    payload = load_json(str(state['layout']))
    payload, errors, context_errors = scoped_payload(payload,count=state['count'],selected=state['selected'],
        directory=state['directory'],source_sha256=doc['source_sha256'])
    path = folder / 'documents' / doc['id'] / 'extracted.json'
    write_json(str(path), payload)
    return str(path), errors, context_errors


def extract_frozen_documents(dataset, folder, documents, options, *, workers, batch_size, threshold, unit='pages'):
    """Return per-document paths, profiles and worker times; no operational writes."""
    completed, states = {}, {}
    with TemporaryDirectory(prefix='page-ranges-', dir=folder) as temp:
        root = Path(temp)
        with progress_operation('Benchmark | inspect frozen PDFs', total=len(documents)) as progress:
            for doc in documents:
                ident = doc['id']
                try:
                    layout = checked(dataset, doc['layout'], doc['layout_sha256'])
                    pdf = checked(dataset, doc['pdf'], doc['source_sha256'])
                    count = inspect_pdf(str(pdf), str(root / ident / 'inspect.json'))['page_count']
                    selected, planned = selected_ranges(doc,count,unit=unit,batch_size=batch_size,threshold=threshold)
                    ranges = deque(planned)
                    states[ident] = dict(doc=doc, pdf=pdf, layout=layout, count=count, directory=root / ident / 'pages',
                                         selected=selected, ranges=ranges, pending=len(ranges), tasks_planned=len(ranges),
                                         profiles={}, elapsed_seconds=0., worker_pids=set(),
                                         pages_executed=0, failed_ranges=0)
                except ERRORS as exc:
                    completed[ident] = {'error': type(exc).__name__}
                    logger.warning('Benchmark inspect document=%s | %s', ident[:12], type(exc).__name__)
                progress.advance()
            progress.finish(status='partial' if completed else 'success', details=f'inspected={len(states)} failed={len(completed)}')
        # Round-robin ranges from different documents, bounded queue; the exact
        # same range worker and checkpoint validation as the operational task graph.
        queue = deque(states)
        pending = {}
        total = sum(st['pending'] for st in states.values())
        planned_pages = sum(len(st['selected']) for st in states.values())
        logger.info('Benchmark extraction scope | documents=%s pages_planned=%s frozen_context=%s ranges=%s workers=%s',
                    len(states),planned_pages,sum(st['count']-len(st['selected']) for st in states.values()),total,workers)
        failures = 0
        if total:
            with progress_operation(f'Benchmark | extract pages | workers={workers}', total=total) as progress, \
                    ProcessPoolExecutor(max_workers=workers, initializer=setup_logging, initargs=(False,)) as pool:
                while queue or pending:
                    while queue and len(pending) < workers * 2:
                        ident = queue.popleft()
                        state = states[ident]
                        first, last = state['ranges'].popleft()
                        if state['ranges']:
                            queue.append(ident)
                        future = pool.submit(_profiled_range, state['pdf'], first, last, state['directory'], options, ident)
                        pending[future] = ident
                    future = next(completed_with_progress(pending, stage='benchmark page ranges'))
                    ident = pending.pop(future)
                    state = states[ident]
                    try:
                        result = future.result()
                        state['profiles'].update(result['profiles'])
                        state['elapsed_seconds'] += result['elapsed_seconds']
                        state['worker_pids'].add(result['worker_pid'])
                        state['pages_executed'] += result['pages_executed']
                    except ERRORS as exc:
                        failures += 1
                        state['failed_ranges'] += 1
                        logger.warning('Benchmark range document=%s | %s', ident[:12], type(exc).__name__)
                    state['pending'] -= 1
                    progress.advance()
                    if not state['pending']:
                        details = dict(profiles=state['profiles'], worker_seconds=state['elapsed_seconds'],
                                       worker_pids=sorted(state['worker_pids']), pages=len(state['selected']),
                                       context_pages=state['count']-len(state['selected']), document_pages=state['count'],
                                       tasks_planned=state['tasks_planned'], tasks_completed=state['tasks_planned']-state['failed_ranges'],
                                       pages_executed=state['pages_executed'], failed_ranges=state['failed_ranges'])
                        try:
                            details['path'], details['page_errors'], details['context_errors'] = _publish_extracted(state['doc'], state, folder)
                        except ERRORS as exc:
                            details['error'] = type(exc).__name__
                            logger.warning('Benchmark assemble document=%s | %s', ident[:12], type(exc).__name__)
                        completed[ident] = details
                bad = sum('error' in d for d in completed.values())
                page_errors = sum(d.get('page_errors', 0) for d in completed.values())
                progress.finish(status='partial' if failures or bad or page_errors else 'success',
                                details=f'ranges={total} failed_ranges={failures} failed_documents={bad} page_errors={page_errors}')
    return completed
