"""Safe API diagnostics and a metadata-only model access check (no document inference)."""
import re
from datetime import date, datetime, timezone

from core.pipeline.progress import progress_operation


def api_error(exc):
    body = getattr(exc, 'body', None)
    body = body.get('error', body) if isinstance(body, dict) else {}
    body = body if isinstance(body, dict) else {}
    result = {'status': 'error', 'error_type': type(exc).__name__}
    status = getattr(exc, 'status_code', None)
    if isinstance(status, int):
        result['http_status'] = status
    for key, value in (('error_code', body.get('code')), ('error_param', body.get('param')),
                       ('request_id', getattr(exc, 'request_id', None))):
        if isinstance(value, str) and re.fullmatch(r'[A-Za-z0-9_.\[\]-]{1,200}', value):
            result[key] = value
    return result


def check_model_access(client, model='gpt-6.1-terra', *, today=None):
    """Use GET /models/{id}; never send PDFs or start a billable generation."""
    with progress_operation('OpenAI | verifica accesso modello, nessun PDF') as progress:
        progress.set_activity('attesa metadati modello')
        try:
            metadata = client.models.retrieve(model)
        except Exception as exc:
            result = api_error(exc)
            progress.finish(status='failed', details=str(result))
            return result
        shutdown = getattr(metadata, 'shutdown_date', None)
        result = {'status': 'ok', 'model': model, 'inference_verified': False}
        if shutdown is not None:
            try:
                shutdown_day = date.fromisoformat(shutdown)
            except (TypeError, ValueError):
                result.update(status='error', error_code='invalid_shutdown_date')
            else:
                result['shutdown_date'] = shutdown_day.isoformat()
                if shutdown_day <= (today or datetime.now(timezone.utc).date()):
                    result.update(status='error', error_code='model_retired')
        progress.finish(status='success' if result['status']=='ok' else 'failed',
                        details=str(result))
    return result
