"""Conservative resume decisions from existing V2 artifacts, not V1 state files."""

from core.drive.io_json import load_json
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
