"""Resolve claimed Extract inputs against the published S2.1A ledger, read-only."""
from collections import Counter
from contextlib import closing
import json
import logging
from pathlib import Path
import sqlite3
from time import monotonic

from core.documents.collection.plan import STEP, assignment_id, matches_binding
from core.documents.pdf_sources import source_store
from core.drive.io_json import write_json
from core.pipeline.fingerprints import file_digest

logger = logging.getLogger(__name__)


def require_local_models():
    """RapidOCR would otherwise download missing or damaged weights on first inference."""
    try:
        import rapidocr
        from rapidocr import EngineType, LangDet, LangRec, ModelType, OCRVersion
        from rapidocr.inference_engine.base import FileInfo, InferSession, TaskType
    except ImportError as exc:
        raise RuntimeError('Offline Extract requires local RapidOCR or ocr.engine=tesseract') from exc

    models = Path(rapidocr.__file__).parent / 'models'
    for task, language in ((TaskType.DET, LangDet.CH), (TaskType.REC, LangRec.LATIN)):
        info = InferSession.get_model_url(FileInfo(EngineType.ONNXRUNTIME, OCRVersion.PPOCRV5,
                                                   task, language, ModelType.MOBILE))
        path = models / Path(info['model_dir']).name
        if not path.is_file() or file_digest(path) != info['SHA256']:
            raise RuntimeError(f'Offline Extract requires a valid local RapidOCR model: {path.name}')


def resolve_collected(cp, store, db, key, inventory):
    """Read an exact current Collect binding and verify the source bytes."""
    row = db.execute("""SELECT input_id,result FROM checkpoint_units
        WHERE lot=? AND step=? AND unit=? AND state='completed'""",
        (cp.lot, STEP, key.unit)).fetchone()
    if not row:
        raise ValueError('collect_missing')
    item = inventory['included'][key.unit]
    receipt = json.loads(row[1])
    result = receipt['result']
    revision = result['source_revision']
    if (row[0] != assignment_id(inventory['root_id'], item)
            or item.get('source_revision') and item['source_revision'] != revision):
        raise ValueError('source_changed_refresh_scan')
    digest = result['source_sha256']
    # A copied workspace can have a different absolute root. Never open the
    # path in the receipt. Resolve only the bound digest in this workspace.
    if (not revision or receipt['artifacts'] != [{'artifact': result['pdf'], 'sha256': digest}]
            or Path(result['pdf']).name != store.path(digest).name
            or not matches_binding(cp, db, key, result)):
        raise ValueError('collect_invalid')
    path = store.resolve(digest)
    if path is None and not store.path(digest).exists():
        raise FileNotFoundError()
    if path is None:
        raise ValueError('pdf_corrupt')
    if path.stat().st_size != result['size']:
        raise ValueError('collect_invalid')
    return digest, path, revision


class OfflineSources:
    def __init__(self, cp, root):
        self.started = monotonic()
        self.cp = cp
        self.store = source_store(root)
        self.report = Path(root) / 'documents' / 'offline.report.json'
        self.sources = {}
        self.blocked = {}
        self.reused = 0
        logger.info('Extract offline | %s | inventario e checkpoint', cp.lot)

    def resolve(self, db, key, inventory):
        return resolve_collected(self.cp, self.store, db, key, inventory)

    def select(self, claims, selected, inventory, monitor):
        # No SQLite writer lock while reading PDF bytes. Never consume a retry
        # for a missing prerequisite, even on repeated offline attempts.
        with closing(sqlite3.connect(self.cp.path.as_uri() + '?mode=ro', uri=True)) as db:
            for unit in sorted(selected):
                try:
                    with monitor.processing(unit, wait="verifica PDF"):
                        self.sources[unit] = self.resolve(db, claims[unit].key, inventory)
                except FileNotFoundError:
                    self.blocked[unit] = 'pdf_missing'
                except (KeyError, TypeError, ValueError, OSError) as exc:
                    code = str(exc)
                    self.blocked[unit] = code if code in (
                        'collect_missing', 'source_changed_refresh_scan', 'pdf_corrupt') else 'collect_invalid'
                if unit in self.blocked:
                    monitor.document(unit, "skipped")
        if self.blocked:
            logger.warning('Extract offline | bloccati=%s | Collect --verify oppure Scan --refresh '
                           'per revisioni cambiate, poi Collect', dict(Counter(self.blocked.values())))
        return set(self.sources)

    def finish(self, report, *, pending=0):
        stats = report['stats'].copy()
        stats['documents_reused'] = self.reused + stats.get('documents_reused', 0)
        stats.update(available=self.reused + len(self.sources), blocked=len(self.blocked), pending=pending)
        stats.setdefault('ocr_pages_executed', 0)
        reasons = dict(Counter(self.blocked.values()))
        summary = dict(status=report['status'], stats=stats, blocked_reasons=reasons,
                       outputs={'report_json': str(self.report)}, duration_s=round(monotonic()-self.started, 3))
        write_json(str(self.report), dict(summary, blocked=self.blocked, extraction=report.get('outputs')))
        logger.info('Extract offline | %s | stato=%s disponibili=%d riusi=%d bloccati=%d pendenti=%d '
                    'successi=%d errori=%d | %.1fs | report=%s', self.cp.lot, report['status'],
                    stats['available'], stats['documents_reused'], len(self.blocked), pending,
                    stats.get('succeeded', 0), stats.get('failed', 0), summary['duration_s'], self.report)
        return summary
