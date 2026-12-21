"""Stage authorized v2 readings without activating Workspace corrections."""
import json


def stage_readings(root, payload, authorized, *, ingest):
    from core.drive.scan.inventory import location
    from core.workspace.store import Workspace

    path, lot = location(root)
    if (not isinstance(payload, dict) or payload.get('schema') != 'nursind.observations.v2'
            or not isinstance(payload.get('source'), dict) or payload['source'].get('type') != 'ai'
            or not isinstance(payload.get('pages'), list) or not payload['pages']
            or not all(isinstance(page, dict) for page in payload['pages'])):
        raise ValueError('Risposta Workspace observations.v2 non valida')
    if any((page['page_ref'], page['revision']) not in authorized for page in payload['pages']):
        raise ValueError('Risposta con pagina o revisione fuori dal pacchetto')
    persisted = Workspace(path).stage_ai(lot, payload, ingest=ingest)
    fulfilled = [[page['page_ref'], page['revision']] for page in payload['pages'] if page.get('status') == 'ok']
    return dict(total=len(authorized), accepted=len(fulfilled), rejected=len(authorized) - len(fulfilled),
                persisted=persisted, blocked=False, fulfilled=fulfilled)


def stage_response(root, response, authorized, *, ingest):
    return stage_readings(root, json.loads(response.read_text(encoding='utf-8-sig')), authorized, ingest=ingest)
