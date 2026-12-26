"""Opt-in semantic pipeline, with review as a separate user-operated stage."""
import logging

from core.pipeline.progress import progress_operation
from core.pipeline.checkpoint_modes import CHECKPOINT_ACTIONS, ExecutionMode
from core.semantic.parse_runtime import parse_config
from core.semantic.source import parser_lock
from core.semantic.merge import merge_integrations
from core.semantic.downstream import filter_effective, current_filtered

logger = logging.getLogger(__name__)

STEPS = ('scan','collect_pdfs','extract_documents','parse_documents','merge_integrations','filter_events',
         'pair_events','enrich_shifts','summarize_shifts')


def run_parse(config, verbose):
    return parse_config(config, verbose)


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
    with run_lease(parser_lock(paths.pipeline_root)):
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


def run(config, steps=None, verbose=False, *, resume=False, mode=None, offline=False, ocr_recovery=False):
    from core.semantic.resume import decision
    actions = dict(merge_integrations=run_merge, filter_events=run_filter,
                   pair_events=run_pair, enrich_shifts=run_enrich, summarize_shifts=run_summary)
    selected = select_steps(steps=steps) if steps is None or steps else []
    if offline and selected != ['extract_documents']:
        raise ValueError('Offline execution requires extract_documents alone')
    legacy_resume = resume or mode in (ExecutionMode.RESUME, ExecutionMode.VERIFY)
    mode = ExecutionMode(mode or ExecutionMode.RESUME)
    outcomes = []
    with progress_operation(f"Pipeline v2 | {config.paths.pipeline_root}", total=len(selected)) as pipeline:
        for name in STEPS:
            if name in selected:
                with progress_operation(f"Pipeline v2 | {name}") as stage:
                    migrated = name in CHECKPOINT_ACTIONS
                    action, reason = (decision(config, name, mode=mode) if migrated or legacy_resume
                                      or mode == ExecutionMode.REFRESH else ('run', 'explicit execution'))
                    outcomes.append({'step': name, 'action': action, 'reason': reason})
                    if action == 'reuse':
                        stage.finish(details=f"riuso verificato | {reason}")
                    else:
                        options = {'offline': True} if offline else {}
                        report = (CHECKPOINT_ACTIONS[name](config, verbose, mode=mode, **options) if migrated
                                  else actions[name](config,verbose))
                        if migrated and (not isinstance(report, dict) or report.get('status') not in
                                         {'ok', 'warning', 'interrupted'}):
                            raise ValueError(f'Migrated stage {name} must return explicit status')
                        if isinstance(report, dict) and (migrated or isinstance(report.get('stats'), dict)):
                            stats = report.get('stats', {})
                            counts = {k:v for k,v in stats.items() if isinstance(v, int)}
                            outcomes[-1]["status"] = report.get("status", "ok")
                            if "progress" in report:
                                outcomes[-1]["progress"] = report["progress"]
                            if name == "collect_pdfs":
                                outcomes[-1]["collection"] = report
                            if name == "extract_documents":
                                outcomes[-1]["stats"] = {k: counts[k] for k in (
                                    "queued", "succeeded", "failed", "skipped_included", "pages_executed",
                                    "pages_reused", "documents_reused", "available", "blocked", "pending",
                                    "ocr_pages_executed", "reused") if k in counts}
                                if offline:
                                    outcomes[-1]["blocked_reasons"] = report["blocked_reasons"]
                                if "outputs" in report:
                                    outcomes[-1]["report"] = report["outputs"]["report_json"]

                            stage.finish(status='partial' if stats.get('files_error') or report.get("status") in {"warning", "interrupted"} else None,
                                         details=f"contatori={counts}")
                    if (name == 'extract_documents' and ocr_recovery
                            and (action == 'reuse' or outcomes[-1].get('status') == 'ok')):
                        # Both verified reuse and a successful checkpoint execution share this hook.
                        # recover_lot owns its separate lease, exact-input checkpoints and per-page cell budget.
                        try:
                            from core.documents.ocr_recovery import recover_lot
                            recovered = recover_lot(config.paths.pipeline_root)
                            outcomes[-1]['ocr_recovery'] = {k: recovered[k] for k in ('status', 'report', 'stats')}
                        except Exception as exc:
                            # Shadow evidence must never invalidate a successful Extract or block Parse.
                            logger.warning('OCR recovery shadow failed: %s', type(exc).__name__)
                            outcomes[-1]['ocr_recovery'] = {'status': 'warning', 'error': type(exc).__name__}
                pipeline.advance()
                if action == 'reuse':
                    continue
                if outcomes[-1].get("status") == "interrupted" or (
                        migrated and outcomes[-1].get("status") != "ok"):
                    if name == 'scan' and 'collect_pdfs' in selected:
                        from time import monotonic
                        from core.documents.collection.reports import blocked
                        outcomes[-1]['collection'] = blocked(config.paths.pipeline_root, monotonic(), 'scan_incomplete')
                    break
        partial = any(item.get("status") in {"warning", "interrupted"} for item in outcomes)
        pipeline.finish(status="partial" if partial else None,
                        details=f"step eseguiti={pipeline.done}/{len(selected)} | output={config.paths.pipeline_root}")
        return {'steps': [name for name in STEPS if name in selected], 'outcomes': outcomes, 'output': str(config.paths.pipeline_root)}
