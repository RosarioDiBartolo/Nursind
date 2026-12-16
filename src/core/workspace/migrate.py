"""Explicit, resumable import of a block; never rebuild a lot from its legacy Effective."""
import logging
from pathlib import Path
from core.workspace.discovery import discover_lots
from core.pipeline.progress import progress_operation

logger=logging.getLogger(__name__)


def import_block(workspace,runs,block=None):
    runs=Path(runs).resolve(strict=True)
    lots=discover_lots(runs)
    selected={lot:root for lot,root in lots.items() if block is None or lot.startswith(block+'/')}
    if not selected:
        raise ValueError('No lots found in requested scope')
    workspace.initialize()
    report=[]
    with progress_operation('Workspace | importazione lotti',total=len(selected)) as progress:
        for lot,root in sorted(selected.items()):
            progress.set_activity(f'lotto={lot}')
            try:
                status=workspace.status(lot)
                if status['managed']:
                    if status['projection_current']:
                        row=dict(status='already_current')
                    else:
                        row=dict(status='refreshed',**workspace.refresh(lot))
                elif not (root/'parsed/run_manifest.json').is_file():
                    row=dict(status='missing_parsed')
                else:
                    row=dict(status='imported',**workspace.import_lot(lot,root))
            except Exception as exc:
                logger.warning('Workspace | lotto=%s | errore=%s',lot,type(exc).__name__)
                row=dict(status='failed',error=type(exc).__name__,detail=str(exc))
            report.append(dict(lot=lot,**row))
            progress.advance()
        counts={kind:sum(r['status']==kind for r in report) for kind in
                ('imported','refreshed','already_current','missing_parsed','failed')}
        progress.finish(status='partial' if counts['failed'] or counts['missing_parsed'] else 'success',
                        details=str(counts))
    return dict(counts=counts,lots=report)
