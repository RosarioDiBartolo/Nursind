"""Standalone S1 adapter for PDF collection, including offline receipt checks."""
from functools import partial
import logging
from time import monotonic

from core.documents.collection.plan import STEP, prepare, summary, valid_receipt
from core.documents.collection.reports import COUNTS, blocked, publish
from core.documents.collection.transfer import dispatch
from core.documents.pdf_sources import source_store
from core.drive.scan.inventory import location
from core.pipeline.checkpoint_modes import ExecutionMode
from core.pipeline.checkpoint_plan import WorkKey
from core.workspace.store import Workspace

logger = logging.getLogger(__name__)


def collect_pdfs(config, verbose=False, *, mode=ExecutionMode.RESUME):
    started = monotonic()
    root = config.paths.pipeline_root
    path, lot = location(root)
    settings = config.step('extract_documents')
    workers = int(settings.get('download_workers') or settings.get('workers', 8))
    if workers < 1:
        raise ValueError('Positive download_workers required')
    logger.info('Collect PDF | %s | inventario | modo=%s worker=%d', lot, mode, workers)
    with Workspace(path).checkpoints(lot, recover_steps=(STEP,)) as cp:
        try:
            revision, total, items = prepare(cp, config, resume=mode == ExecutionMode.RESUME)
        except (FileNotFoundError, ValueError, KeyError) as exc:
            code = str(exc) if str(exc) in ('scan_incomplete', 'scan_root_mismatch', 'scan_inconsistent') else 'scan_unavailable'
            return blocked(root, started, code)
        invalid = []
        verification = None
        if mode != ExecutionMode.RESUME:
            verification = cp.verify(STEP, on_invalid=invalid.append,
                                     validate_result=partial(valid_receipt, cp, source_store(root)))
            # Explicit operator retry after fixing a permanent failure.
            with cp.transaction() as db:
                failed = [WorkKey(STEP, row[0]) for row in db.execute(
                    "SELECT unit FROM checkpoint_units WHERE lot=? AND step=? AND state='failed' "
                    "AND error<>'source_changed_refresh_scan'",
                    (lot, STEP))]
            if failed:
                cp.invalidate(failed)
        with cp.transaction() as db:
            states = dict(db.execute('SELECT state,count(*) FROM checkpoint_units WHERE lot=? AND step=? GROUP BY state',
                                     (lot, STEP)))
        stats = dict.fromkeys(COUNTS, 0)
        stats.update(included=total, reused=states.get('completed', 0), failed=states.get('failed', 0))
        outstanding = total - stats['reused'] - stats['failed']
        logger.info('Collect PDF | %s | incluse=%d riusi=%d pendenti=%d', lot, total, stats['reused'], outstanding)
        status = 'ok'
        try:
            dispatch(cp, config, items, stats, workers, outstanding)
        except KeyboardInterrupt:
            status = 'interrupted'
        hashes, states, errors = summary(cp)
        available = states.get('completed', 0)
        stats.update(available=available, new=available-stats['reused'],
                     missing=total-available, failed=states.get('failed', 0))
        if invalid:
            with cp.transaction() as db:
                stats['repaired'] = sum(bool(db.execute(
                    "SELECT 1 FROM checkpoint_units WHERE lot=? AND step=? AND unit=? AND state='completed'",
                    (lot, STEP, key.unit)).fetchone()) for key in invalid)
        if available != total and status == 'ok':
            status = 'warning'
        return publish(root, status, started, stats, hashes, errors,
                       inventory_revision=revision, verification=verification)
