"""Read-only run/lot summary and comparison coordinator."""
import logging
from datetime import datetime, timezone
from pathlib import Path

from core.drive.io_json import load_json, write_json
from core.drive.scan.inventory import read_inventory
from core.integration.review import select_lots
from core.pipeline.completion import track_progress
from core.pipeline.progress import progress_operation
from core.semantic.gap_summary import totals
from core.semantic.generation_storage import RECEIPT
from core.semantic.merge import effective_inputs_match, history_revision
from core.semantic.publication import manifest
from core.semantic.run_diagnostic_data import snapshot, compare
from core.semantic.source import current_parsed, StaleParsed, pending_path

logger = logging.getLogger(__name__)
STAGES = ('parsed', 'effective', 'filtered')
SCHEMA = 'nursind.run-diagnostic.v1'
ERRORS = (ValueError, KeyError, TypeError, OSError, RuntimeError)


class AmbiguousPrevious(ValueError):
    def __init__(self, count):
        self.count = count
        super().__init__(f'Generazioni alternative completate: {count}; necessario --baseline')


def _inventory(root):
    with progress_operation('Inventario Scan / Documents'):
        def ids(name):
            path = root / name
            if not path.is_file():
                return None
            return {k for k, item in load_json(str(path))['files'].items() if item.get('type') != 'folder'}

        inventory = read_inventory(root, require_complete=False, strict=False)
        scan = {k for k,item in inventory['included'].items() if item.get('type') != 'folder'} if inventory is not None else None
        included = ids('documents/included_documents.index.json')
        excluded = ids('documents/excluded_documents.index.json')
        result = {k:len(v) for k,v in [('scan_files',scan), ('extracted_documents',included),
                                       ('excluded_documents',excluded)] if v is not None}
        if inventory is not None:
            result['scan_complete'] = inventory['complete']
        if scan is not None and included is not None and excluded is not None:
            result.update(scan_not_accounted_for=len(scan - included - excluded),
                          document_index_conflicts=len(included & excluded))
        return result


def _freshness(root, infos):
    result = {}
    if 'parsed' in infos:
        try:
            if current_parsed(root) != infos['parsed']:
                raise StaleParsed('Manifest changed')
            result['parsed'] = 'current'
        except StaleParsed:
            result['parsed'] = 'pending' if pending_path(root).exists() else 'stale'
    if 'effective' in infos:
        result['effective'] = ('current' if result.get('parsed') == 'current'
                               and effective_inputs_match(infos['effective'], infos['parsed'],
                                                          history_revision(root), root=root) else 'stale')
    if 'filtered' in infos:
        result['filtered'] = ('current' if result.get('effective') == 'current'
                              and infos['filtered']['effective_generation'] == infos['effective']['generation']
                              else 'stale')
    return result


def _previous(root, stage, ident):
    folder = root / stage / 'generations'
    candidates = [p.name for p in folder.iterdir() if p.name != ident and len(p.name) == 64
                  and all(c in '0123456789abcdef' for c in p.name) and (p / RECEIPT).is_file()]
    if len(candidates) != 1:
        raise AmbiguousPrevious(len(candidates))
    return candidates[0]


def _lot(root, stages, baseline, previous):
    errors = {}
    result = {'inventory': {}, 'stages': {}}
    try:
        result['inventory'] = _inventory(root)
    except ERRORS as exc:
        errors['inventory'] = type(exc).__name__
    infos = {}
    # Read parent manifests for freshness; do not load unselected stage data.
    for stage in STAGES[:STAGES.index(stages[-1]) + 1]:
        try:
            if (root / stage / 'run_manifest.json').is_file():
                infos[stage] = manifest(root, stage)
        except ERRORS as exc:
            errors[f'{stage}.manifest'] = type(exc).__name__
    try:
        with progress_operation('Verifica dipendenze delle generazioni'):
            freshness = _freshness(root, infos)
    except ERRORS as exc:
        freshness = {}
        errors['freshness'] = type(exc).__name__
    for stage in stages:
        if stage not in infos:
            result['stages'][stage] = {'status': 'missing'}
            if len(stages) == 1:
                errors.setdefault(stage, 'ManifestMissing')
            continue
        info = infos[stage]
        try:
            with progress_operation(f'Diagnostica {stage}'):
                current = snapshot(root, stage, info['generation'], identities=baseline is not None or previous)
                item = dict(status='published', generation=info['generation'],
                            freshness=freshness.get(stage, 'unknown'), metrics=current.metrics)
                if manifest(root, stage) != info:
                    raise ValueError('Manifest cambiato durante la diagnostica')
                result['stages'][stage] = item
        except ERRORS as exc:
            errors[stage] = type(exc).__name__
            result['stages'][stage] = {'status': 'error'}
            continue
        if previous or baseline is not None:
            try:
                old = (_previous(root, stage, info['generation']) if previous else
                       baseline.get('stages', {}).get(stage, {}).get('generation'))
                if old is None:
                    item['comparison_status'] = 'no_baseline'
                    continue
                with progress_operation(f'Confronto {stage}'):
                    before = current if old == info['generation'] else snapshot(root, stage, old, identities=True)
                    item.update(baseline_generation=old, comparison=compare(before, current))
            except AmbiguousPrevious as exc:
                errors[f'{stage}.comparison'] = str(exc)
                item.update(comparison_status='previous_not_unique', alternate_generations=exc.count)
            except ERRORS as exc:
                errors[f'{stage}.comparison'] = type(exc).__name__
                item['comparison_status'] = 'unavailable'
    # The source of a downstream generation may have changed while reading it.
    # Keep the immutable snapshot, but do not claim its freshness in that case.
    try:
        with progress_operation('Ricontrollo dipendenze'):
            changed = False
            latest = _freshness(root, infos)
            for stage in STAGES[:STAGES.index(stages[-1]) + 1]:
                changed |= (stage in infos and manifest(root, stage) != infos[stage]) or (
                    stage not in infos and (root / stage / 'run_manifest.json').is_file())
                item = result['stages'].get(stage, {})
                if item.get('status') == 'published':
                    if changed:
                        item['freshness'] = 'changed_during_diagnostic'
                        errors[f'{stage}.freshness'] = 'PublicationChanged'
                    else:
                        item['freshness'] = latest.get(stage, 'unknown')
    except ERRORS as exc:
        errors['freshness_recheck'] = type(exc).__name__
        for item in result['stages'].values():
            if item.get('status') == 'published':
                item['freshness'] = 'unknown'
    return result, errors


def _aggregate(lots, stages):
    summary = {}
    for stage in stages:
        items = [lot['stages'][stage] for lot in lots.values()]
        good = [item for item in items if item['status'] == 'published']
        comparisons = [item['comparison'] for item in good if 'comparison' in item]
        summary[stage] = dict(published_lots=len(good), missing_lots=sum(i['status'] == 'missing' for i in items),
                              failed_lots=sum(i['status'] == 'error' for i in items),
                              stale_or_pending_lots=sum(i['freshness'] != 'current' for i in good),
                              metrics=totals(i['metrics'] for i in good), compared_lots=len(comparisons))
        if comparisons:
            summary[stage]['comparison'] = totals(comparisons)
    return summary


def diagnose(run, lots=None, *, stage='all', baseline=None, previous=False, out=None):
    run = Path(run).resolve()
    now = datetime.now(timezone.utc)
    out = Path(out).resolve() if out else run / 'diagnostics' / f'summary-{now:%Y%m%dT%H%M%S%fZ}.json'
    if out.suffix.lower() != '.json' or out.exists() or any(p.casefold() == 'artifacts' for p in out.parts):
        raise ValueError('Indicare un nuovo file JSON esterno agli artifacts')
    stages = STAGES if stage == 'all' else (stage,)
    old = None
    with progress_operation(f'Diagnostica run | {run}') as progress:
        if baseline:
            old = load_json(str(baseline))
            if old['schema'] != SCHEMA or Path(old['run']).resolve() != run:
                raise ValueError('Baseline non compatibile con la run')
        roots = select_lots(run, lots)
        results, errors = {}, {}
        for lot in track_progress(roots, total=len(roots), stage='Diagnostica lotti'):
            logger.info('Diagnostica | lotto=%s', lot)
            result, problems = _lot(roots[lot], stages, old['lots'].get(lot, {}) if old else None, previous)
            results[lot] = result
            if problems:
                errors[lot] = problems
                logger.warning('%s | fasi con errori=%d | dettagli nel report', lot, len(problems))
        progress.phase('Aggregazione e salvataggio report')
        summary = _aggregate(results, stages)
        success = any(item['published_lots'] for item in summary.values()) or (
            stage == 'all' and any(r['inventory'] for r in results.values()))
        status = 'partial' if errors and success else 'failed' if errors else 'success'
        payload = dict(schema=SCHEMA, created_at=now.isoformat(), run=str(run), status=status,
                       report=str(out), inventory=totals(r['inventory'] for r in results.values()),
                       total=summary, lots=results, errors=errors)
        write_json(str(out), payload)
        progress.finish(status=status, details=f'lotti={len(results)} | con errori={len(errors)} | report={out}')
        return payload
