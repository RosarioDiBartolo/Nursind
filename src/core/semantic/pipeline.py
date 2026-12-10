"""Opt-in semantic pipeline, with review as a separate user-operated stage."""
from core.pipeline.progress import progress_operation
from core.semantic.parsing import publish_parsed
from core.semantic.merge import merge_integrations
from core.semantic.downstream import filter_effective, current_filtered

from core.pipeline.runner import SEMANTIC_STEP_ORDER as STEPS, select_pipeline_steps


def run_parse(config,verbose):
    from core.pipeline.steps import run_extract_events_step
    with progress_operation(f"Parse Documents | {config.paths.pipeline_root}") as progress:
        progress.phase("Parse Documents | motori strutturali")
        report = run_extract_events_step(config,verbose)
        progress.phase("Parse Documents | modello semantico")
        result = publish_parsed(config.paths.pipeline_root)
        stats = report.get('stats', {}) if isinstance(report, dict) else {}
        counts = {k:v for k,v in stats.items() if isinstance(v, int)}
        progress.finish(status='partial' if stats.get('files_error') or stats.get('pages_error') or stats.get('review_pages') else None,
                        details=f"documenti={len(result['document_hashes'])} | contatori parser={counts} | output={config.paths.pipeline_root / 'parsed/run_manifest.json'}")


def run_merge(config,verbose):
    merge_integrations(config.paths.pipeline_root)


def run_filter(config,verbose):
    filter_effective(config.paths.pipeline_root)


def run_pair(config,verbose):
    from core.pipeline.steps import build_pair_options
    from core.shifts.pairing.runtime import run_from_options
    from core.pipeline.task_store import run_lease
    paths = config.paths
    # Separate output tree prevents stale v1 or previous v2 shift files mixing.
    with run_lease(paths.events_dir/'.event-writer.lock'):
        filtered = current_filtered(paths.pipeline_root)
        out = paths.pipeline_root/'semantic_shifts'/filtered.name/'shifts'
        return run_from_options(build_pair_options(config, verbose, input_dir=filtered,
                output_dir=out, report_json=out/'pair_employee_events.report.json'))


def run_enrich(config,verbose):
    from core.pipeline.steps import build_enrichment_options
    from core.shifts.enrichment.service import run_from_options
    paths = config.paths
    filtered = current_filtered(paths.pipeline_root)
    base = paths.pipeline_root/'semantic_shifts'/filtered.name
    return run_from_options(build_enrichment_options(config, verbose, input_dir=base/'shifts',
        output_dir=base/'enrichment', report_json=base/'enrichment/turni_enrichment.stats.json'))


def run_summary(config,verbose):
    from core.pipeline.steps import build_summary_options
    from core.shifts.summary.service import run_from_options
    filtered = current_filtered(config.paths.pipeline_root)
    base = config.paths.pipeline_root/'semantic_shifts'/filtered.name
    return run_from_options(build_summary_options(config, verbose, enriched_dir=base/'enrichment',
        output_path=base/'aggregation/turni_employee_summary.csv',
        report_json=base/'aggregation/turni_employee_summary.report.json'))


def run(config, steps=None, verbose=False, *, start=None, end=None, skip=None):
    from core.pipeline.steps import run_scan_step,run_extract_documents_step
    actions = dict(zip(STEPS,(run_scan_step,run_extract_documents_step,run_parse,run_merge,
                              run_filter,run_pair,run_enrich,run_summary)))
    selected = select_pipeline_steps(steps=steps, start=start, end=end, skip=skip, semantic=True)
    with progress_operation(f"Pipeline v2 | {config.paths.pipeline_root}", total=len(selected)) as pipeline:
        for name in STEPS:
            if name in selected:
                with progress_operation(f"Pipeline v2 | {name}") as stage:
                    report = actions[name](config,verbose)
                    if isinstance(report, dict) and isinstance(report.get('stats'), dict):
                        stats = report['stats']
                        counts = {k:v for k,v in stats.items() if isinstance(v, int)}
                        stage.finish(status='partial' if stats.get('files_error') else None,
                                     details=f"contatori={counts}")
                pipeline.advance()
        pipeline.finish(details=f"step eseguiti={pipeline.done}/{len(selected)} | output={config.paths.pipeline_root}")
    return selected
