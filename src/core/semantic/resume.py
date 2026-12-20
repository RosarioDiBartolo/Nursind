"""Conservative resume decisions from existing V2 artifacts, not V1 state files."""
import csv

from core.drive.io_json import load_json
from core.drive.text_extraction_csv import find_text_extraction_csvs, read_text_extraction_rows
from core.events.extraction.selective_pages import input_identities
from core.events.extraction.versioning import current_parser, parser_config
from core.semantic.source import current_parsed, parser_manifest, verify_parsed, source_receipt
from core.semantic.input_coverage import verify_inputs
from core.semantic.publication import generation
from core.tools.consegna.resume_plan import document_audit
from core.pipeline.checkpoint_modes import CHECKPOINT_ACTIONS, ExecutionMode


def decision(config, step, *, mode=ExecutionMode.VERIFY):
    """Reuse only positively verified stages; unknown or incomplete work is rerun."""
    mode = ExecutionMode(mode)
    if step in CHECKPOINT_ACTIONS:
        return 'run', f'checkpoint coordinator: {mode.value}'
    if mode == ExecutionMode.REFRESH:
        return 'run', 'explicit source refresh'
    p = config.paths
    try:
        if step == 'scan':
            index = load_json(str(p.scan_included_index))
            report = load_json(str(p.scan_report))
            if (index.get('root_id') == config.drive_root_id and isinstance(index.get('files'), dict)
                    and p.scan_filtered_index.is_file() and report.get('employee_failed') == 0):
                return 'reuse', 'existing complete local inventory'
        elif step == 'extract_documents':
            settings = config.step('extract_documents')
            if settings.get('reprocess_included') or settings.get('reprocess_excluded') or settings.get('reprocess_pages'):
                return 'run', 'explicit extraction retry'
            from core.documents.checkpoint_history import pending_refreshes
            if pending_refreshes(p.documents_dir):
                return 'run', 'unfinished explicit extraction refresh'
            audit = document_audit(config)
            if (not audit['file_ids'] and p.documents_report.is_file()
                    and p.documents_excluded_index.is_file()):
                return 'reuse', 'all inventoried documents present and readable'
        elif step == 'parse_documents':
            settings = config.step('extract_events')
            if settings.get('only_incomplete_pages'):
                return 'run', 'explicit selective parsing'
            info = current_parsed(p.pipeline_root)
            if not source_receipt(p.pipeline_root, info).is_file():
                return 'run', 'adopt the existing parsed generation before resuming'
            prior = parser_manifest(p.pipeline_root, info) or {}
            current = current_parser()
            if (prior.get('status') == 'complete'
                    and not prior.get('mixed_parser_versions')
                    and all(prior.get(k) == current[k] for k in ('parser_version', 'engines', 'calendar_year', 'code_fingerprint'))
                    and prior.get('config') == parser_config(settings.get('max_unmatched_examples_per_file', 5))):
                files = find_text_extraction_csvs(p.documents_dir)
                if files:
                    digest, _ = input_identities(read_text_extraction_rows(files, hydrate_text=False),
                                                 str(p.documents_dir))
                    if prior.get('input_fingerprint') == digest:
                        verify_parsed(p.pipeline_root, info)
                        pages = generation(p.pipeline_root, 'parsed', info) / 'pages.csv'
                        with pages.open(encoding='utf-8-sig', newline='') as stream:
                            verify_inputs(p.pipeline_root, csv.DictReader(stream))
                        return 'reuse', 'sealed parser generation matches document inputs, configuration and parser fingerprint'
        elif step in ('merge_integrations', 'filter_events'):
            return 'run', 'canonical stage verifies and reuses matching generations internally'
    except (OSError, ValueError, KeyError, TypeError, RuntimeError) as exc:
        return 'run', f'cannot establish reuse: {type(exc).__name__}'
    return 'run', 'no verified reusable output'


def plan(config, steps, *, mode=ExecutionMode.VERIFY, legacy_resume=True):
    """No writes; decisions after a planned upstream execution are provisional."""
    result = []
    upstream = False
    for step in steps:
        if step in CHECKPOINT_ACTIONS or legacy_resume or mode == ExecutionMode.REFRESH:
            action, reason = decision(config, step, mode=mode)
        else:
            action, reason = 'run', 'legacy explicit execution'
        if upstream:
            action, reason = 'run', 'recheck after upstream stage'
        result.append(dict(step=step, action=action, reason=reason))
        upstream = upstream or action == 'run'
    return result
