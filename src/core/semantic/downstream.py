"""Filter an immutable effective generation and guard downstream freshness."""
from core.drive.io_json import load_json
from core.pipeline.progress import progress_operation, current_operation
from core.events.filtering.service import build_filter_midnight_events_from_dir
from core.pipeline.task_store import run_lease
from core.semantic.merge import history_revision
from core.semantic.publication import generation, manifest, expected_files
from core.semantic.source import current_parsed, parser_lock, verify_parsed
from core.semantic.generation_storage import PROTOCOL, generation_identity, publish_generation, verify_generation

FILTERED_FILES = ("events.cleaned.csv", "removed_midnight.csv", "filter_report.json")


def current_effective(root):
    info = manifest(root,'effective')
    parsed = current_parsed(root)
    if (info['parser_revision'] != parsed['parser_revision'] or info['parsed_generation'] != parsed['generation']
            or info['history_revision'] != history_revision(root)):
        raise ValueError('Effective Documents is stale: run Merge Integrations')
    verify_parsed(root, parsed)
    verify_generation(generation(root, 'effective', info), info, expected_files(info))
    return info


def current_filtered(root):
    info = manifest(root,'filtered')
    if info['effective_generation'] != current_effective(root)['generation']:
        raise ValueError('Filtered events are stale: run Filter Midnights (v2)')
    target = generation(root,'filtered',info)
    verify_generation(target, info, FILTERED_FILES)
    return target


def _filter_effective(root):
    current_operation().phase('Filter Midnights | acquisizione lock artefatti')
    with run_lease(parser_lock(root)):
        current_operation().phase('Filter Midnights | verifica generazione effective')
        info = current_effective(root)
        ident = generation_identity(['filter_midnights.v1', info['generation']])
        result = {'schema_version':1,'stage':'filtered','generation':ident,
                  'effective_generation':info['generation'], 'publication_protocol':PROTOCOL}

        def build(output):
            current_operation().phase('Filter Midnights | filtro e scrittura eventi')
            report = build_filter_midnight_events_from_dir(
                input_dir=str(generation(root,'effective',info)), output_dir=str(output),
                report_json=str(output/'filter_report.json'), removed_csv=str(output/'removed_midnight.csv'))
            if report['stats']['files_error'] or report['stats']['files_processed'] != 1:
                raise RuntimeError('Filter Midnights failed')

        reused = publish_generation(root, 'filtered', result,
            FILTERED_FILES, build)
        stats = load_json(str(generation(root,'filtered',result)/'filter_report.json'))['stats']
        current_operation().finish(details=f"riuso={reused} | righe input={stats.get('rows_in', 'n/d')} | rimosse={stats.get('rows_removed_midnight', 'n/d')} | output={root / 'filtered/run_manifest.json'}")
        return result


def filter_effective(root):
    with progress_operation(f'Filter Midnights | {root}'):
        result = _filter_effective(root)
        return result
