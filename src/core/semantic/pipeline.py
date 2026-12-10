"""Opt-in semantic pipeline, with review as a separate user-operated stage."""
from core.pipeline.progress import progress_operation
from core.semantic.parsing import publish_parsed
from core.semantic.merge import merge_integrations
from core.semantic.downstream import filter_effective, current_filtered

STEPS = ('scan','extract_documents','parse_documents','merge_integrations','filter_events',
         'pair_events','enrich_shifts','summarize_shifts')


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
        return result


def run_merge(config,verbose):
    return merge_integrations(config.paths.pipeline_root)


def run_filter(config,verbose):
    return filter_effective(config.paths.pipeline_root)


def run_pair(config,verbose):
    from core.shifts.pairing.options import PairEmployeeEventsOptions
    from core.shifts.pairing.runtime import run_from_options
    from core.pipeline.task_store import run_lease
    paths = config.paths
    settings = config.step('pair_events')
    # Separate output tree prevents stale v1 or previous v2 shift files mixing.
    with run_lease(paths.events_dir/'.event-writer.lock'):
        filtered = current_filtered(paths.pipeline_root)
        out = paths.pipeline_root/'semantic_shifts'/filtered.name/'shifts'
        return run_from_options(PairEmployeeEventsOptions(input_dir=str(filtered),output_dir=str(out),
                report_json=str(out/'pair_employee_events.report.json'),max_gap_hours=float(settings.get('max_gap_hours',16)),
                keep_inferred_column=bool(settings.get('keep_inferred_column',False)),verbose=verbose))


def run_enrich(config,verbose):
    from core.shifts.enrichment.options import TurniEnrichmentOptions
    from core.shifts.enrichment.service import run_from_options
    paths = config.paths
    settings = config.step('enrich_shifts')
    filtered = current_filtered(paths.pipeline_root)
    base = paths.pipeline_root/'semantic_shifts'/filtered.name
    return run_from_options(TurniEnrichmentOptions(input_dir=str(base/'shifts'),output_dir=str(base/'enrichment'),
        report_json=str(base/'enrichment/turni_enrichment.stats.json'),min_hours=float(settings.get('min_hours',6)),
        include_holidays=bool(settings.get('include_holidays',True)),verbose=verbose))


def run_summary(config,verbose):
    from core.config_values import optional_int
    from core.shifts.summary.options import TurniEmployeeSummaryOptions
    from core.shifts.summary.service import run_from_options
    settings = config.step('summarize_shifts')
    filtered = current_filtered(config.paths.pipeline_root)
    base = config.paths.pipeline_root/'semantic_shifts'/filtered.name
    fmt = settings.get('format','csv')
    return run_from_options(TurniEmployeeSummaryOptions(enriched_dir=str(base/'enrichment'),
        out=str(base/'aggregation'/('turni_employee_summary.'+fmt)),
        report_json=str(base/'aggregation/turni_employee_summary.report.json'),
        year_start=optional_int(settings.get('year_start')),year_end=optional_int(settings.get('year_end')),
        output_format=fmt,min_hours=settings.get('min_hours'),verbose=verbose))


def select_steps(*, steps=None, start=None, end=None, skip=None):
    from core.pipeline.runner import select_pipeline_steps
    return select_pipeline_steps(steps=steps, start=start, end=end, skip=skip,
                                 order=STEPS, aliases={
                                     'extract_events': 'parse_documents',
                                     'filter_midnight': 'filter_events',
                                     'filter_effective': 'filter_events',
                                 })


def run(config, steps=None, verbose=False):
    from core.pipeline.steps import run_scan_step,run_extract_documents_step
    actions = dict(zip(STEPS,(run_scan_step,run_extract_documents_step,run_parse,run_merge,
                              run_filter,run_pair,run_enrich,run_summary)))
    selected = select_steps(steps=steps) if steps is None or steps else []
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
        return {'steps': [name for name in STEPS if name in selected], 'output': str(config.paths.pipeline_root)}
