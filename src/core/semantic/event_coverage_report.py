"""Read active Effective publications and save an independent punch coverage audit."""
from pathlib import Path
import logging

from core.drive.io_json import load_json, write_json
from core.errors import PipelineError
from core.integration.review import select_lots
from core.pipeline.fingerprints import file_digest
from core.pipeline.progress import progress_operation
from core.semantic.event_coverage import aggregate, summarize_documents
from core.semantic.generation_storage import receipt_files
from core.semantic.publication import manifest, generation, expected_files, read_documents

logger = logging.getLogger(__name__)


def audit_lot(root):
    info = manifest(root, 'effective')
    folder = generation(root, 'effective', info)
    checks = receipt_files(folder, info, expected_files(info))
    path = folder / 'merge_report.json'
    if checks.get(path.name) != file_digest(path):
        raise ValueError('Checksum merge_report non valido')
    report = load_json(str(path))
    result = summarize_documents(read_documents(root, 'effective', info),
                                 report.get('ai_review', {}).get('decisions', ()))
    if manifest(root, 'effective')['generation'] != info['generation']:
        raise ValueError('Generazione Effective cambiata durante la diagnostica')
    return dict(generation=info['generation'], **result)


def audit_run(run, lots=None, out=None):
    run = Path(run).resolve()
    out = Path(out) if out is not None else run / 'diagnostics' / 'event_coverage.json'
    out = out.resolve()
    # Do not publish a diagnostic into the immutable or operational artifact tree.
    if any(p.casefold() == 'artifacts' for p in out.parts):
        raise ValueError('Il report deve essere esterno agli artifacts')
    results, errors = {}, {}
    roots = select_lots(run, lots)
    with progress_operation('Copertura timbrature AI', total=len(roots)) as progress:
        for lot, root in roots.items():
            progress.set_activity(lot)
            try:
                result = audit_lot(root)
                results[lot] = result
                s = result['summary']
                logger.info('%s | osservate=%d | rappresentate=%d | non recuperate=%d',
                            lot, s['observed_ai'], s['represented'], s['not_recovered'])
            except (PipelineError, ValueError, KeyError, TypeError, OSError, RuntimeError) as exc:
                errors[lot] = str(exc)
                logger.error('%s | %s', lot, exc)
            finally:
                progress.advance()
        totals = aggregate(result['summary'] for result in results.values())
        status = 'failed' if not results and errors else 'partial' if errors else 'success'
        payload = dict(schema_version=1, status=status, scope='direct_ai_review',
                       run=str(run), total=totals, lots=results, errors=errors)
        write_json(str(out), payload)
        progress.finish(status=status, details=f'lotti={len(results)} | errori={len(errors)} | report={out}')
    return dict(status=status, total=totals, report=str(out),
                lots={lot: dict(generation=result['generation'], **result['summary'])
                      for lot, result in results.items()}, errors=errors)
