"""Stage authorized v2 readings without activating Workspace corrections."""
from collections import Counter
from hashlib import sha256
import json

from core.integration.revision_values import event_attributes
from core.integration.validation import event_minute
from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation
from core.workspace.saved_coverage_receipts import _digest, _reading_digest, _review_key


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


def _events(db, lot, ref):
    rows = db.execute("SELECT payload FROM ready_projection WHERE lot=? AND ref=?", (lot, ref))
    return (json.loads(row[0]) for row in rows)


def before_signature(db, lot, ref):
    return events_signature(_events(db, lot, ref))


def events_signature(events):
    """PIL-56 signature uses the stored timestamp and source, including duplicates."""
    items = sorted((e['event_ts'][:10], e['event_time_hhmm'], e['event_kind'],
                    str(e.get('source_event_ref')), e.get('source_origin', ''))
                   for e in events)
    return sha256(json.dumps(items, sort_keys=True, ensure_ascii=True).encode()).hexdigest()


def _identity(db, lot, ref, digest, number):
    row = db.execute("""SELECT json_extract(payload,'$.source_sha256'),json_extract(payload,'$.page')
                        FROM explorer_projection WHERE lot=? AND ref=? AND stage='effective'""",
                     (lot, ref)).fetchone()
    if (not _digest(digest) or type(number) is not int or number < 1
            or not row or tuple(row) != (digest, number)):
        raise ValueError('Identità fisica della pagina non verificata')


def matches_effective(db, lot, ref, page):
    """Compare documentary dates, never merging 24:00 with the next day's 00:00."""
    try:
        meta = page['metadata']
        if (page['page_ref'] != ref or page['status'] != 'ok' or meta['scope'] != 'whole_source_page'
                or meta['whole_page_success'] is not True or meta['limit'] is not None
                or _reading_digest(page['observations']) != meta['reading_sha256']):
            return False
        _identity(db, lot, ref, page['source_digest'], meta['page_no'])
        expected = Counter((o['date'], o['time'], o['direction']) for o in page['observations'])
        actual = Counter()
        for event in _events(db, lot, ref):
            attrs = event_attributes({'value': event, 'anchor': {}})
            if event_minute(attrs) != event['event_ts'][:16].replace('T', ' '):
                return False
            actual[attrs['date'], attrs['time'], attrs['direction']] += 1
        return actual == expected
    except (TypeError, KeyError, ValueError, OverflowError):
        return False


def checked_reading(db, lot, ref, source_id):
    """Return one verified whole-page reading independently of its activation."""
    rows = db.execute("""
        SELECT c.revision,c.detail,s.payload FROM changes c JOIN sources s ON s.lot=c.lot
        WHERE c.action='stage_ai' AND s.kind='ai' AND s.id=? AND s.lot=? AND s.ref=?
          AND CASE WHEN json_valid(c.detail) THEN json_extract(c.detail,'$.review_scope.source_id') END=s.id
          AND c.revision <= (SELECT value FROM metadata WHERE key='revision')
    """, (source_id, lot, ref)).fetchall()
    try:
        (revision, detail, payload), = rows
        body = json.loads(payload)
        record = json.loads(detail)
        if not _review_key(revision, record, source_id, lot, ref, body):
            raise ValueError
        page, = body['pages']
        for field in ('assignment', 'pilot_id'):
            if field in record and record[field] != page['metadata'][field]:
                raise ValueError
        _identity(db, lot, ref, page['source_digest'], page['metadata']['page_no'])
        return page
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError('Ricevuta integrale assente o non valida') from exc


def stage_page(ws, db, lot, ref, *, assignment, pilot_id, agent, expected_revision,
               source_digest, page_no, before_events_sha256, observations, reading_sha256,
               whole_page_success, limit=None):
    """Stage a single authorized response. The caller owns commit and rollback."""
    if not db.in_transaction:
        raise ValueError('Transazione Workspace richiesta')
    if (not all(isinstance(s, str) and s.strip() for s in (assignment, pilot_id, agent, lot, ref))
            or type(expected_revision) is not int or expected_revision < 0
            or type(whole_page_success) is not bool
            or (whole_page_success and limit is not None)
            or (not whole_page_success and (not isinstance(limit, str) or not limit.strip()))):
        raise ValueError('Mandato o portata della lettura non validi')
    try:
        if _reading_digest(observations) != reading_sha256:
            raise ValueError
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError('Osservazioni o impronta di lettura non valide') from exc
    with progress_operation('Workspace | ricezione singola pagina AI', total=1) as op:
        ws._require_projection(db, lot)
        _identity(db, lot, ref, source_digest, page_no)
        parsed = ws._parsed_page(db, lot, ref)
        context = parsed['integration_context']
        # Parsed can store the original page number as canonical decimal text.
        original_number = context['page'].get('page_no')
        if (type(original_number) not in (int, str) or str(original_number) != str(page_no)
                or context['page'].get('source_digest') != source_digest
                or context['page'].get('source_mismatch')):
            raise ValueError('Origine Parsed diversa dal mandato')
        status = 'ok' if whole_page_success else 'partial'
        meta = dict(assignment=assignment, pilot_id=pilot_id, prior_revision=expected_revision,
                    page_no=page_no, before_events_sha256=before_events_sha256, reading_sha256=reading_sha256,
                    scope='whole_source_page' if whole_page_success else 'partial',
                    whole_page_success=whole_page_success, limit=limit)
        page = dict(page_ref=ref, revision=context['revision'], source_digest=source_digest,
                    observations=observations, status=status, metadata=meta)
        body = dict(schema='nursind.observations.v2', pages=[page],
                    source=dict(type='ai', agent=agent, run_id=assignment))
        ident = fingerprint([lot, ref, 'ai', body])
        detail = dict(sources=[ident], assignment=assignment, pilot_id=pilot_id)
        if whole_page_success:
            detail['review_scope'] = dict(schema='nursind.review_receipt.v1', source_id=ident,
                reading_sha=fingerprint(page), page_key=f'{source_digest}-{page_no}', assignment=assignment,
                scope=meta['scope'], status=status, verified_by='coordinator', prior_revision=expected_revision)
        prior = db.execute("""SELECT revision,detail FROM changes WHERE action='stage_ai'
                              AND json_extract(detail,'$.assignment')=?
                              AND json_extract(detail,'$.pilot_id')=?""", (assignment, pilot_id)).fetchall()
        if prior:
            previous = db.execute("SELECT payload FROM sources WHERE id=? AND lot=? AND ref=? AND kind='ai'",
                                  (ident, lot, ref)).fetchone()
            if (len(prior) != 1 or json.loads(prior[0][1]) != detail
                    or not previous or json.loads(previous[0]) != body):
                raise ValueError('Conflitto con una lettura già ricevuta')
            revision = prior[0][0]
        else:
            ws._check(db, expected_revision)
            if before_signature(db, lot, ref) != before_events_sha256:
                raise ValueError('Impronta iniziale degli eventi diversa')
            if db.execute("SELECT 1 FROM sources WHERE id=?", (ident,)).fetchone():
                raise ValueError('Fonte preesistente senza mandato corrispondente')
            ws._insert_ai(db, lot, body, [{'pages': [parsed]}], activate=False)
            revision = ws._record(db, 'stage_ai', lot, detail=detail)
        if whole_page_success:
            checked_reading(db, lot, ref, ident)
        op.advance()
        op.finish(status='success' if whole_page_success else 'partial',
                  details=f'1/1 status={status} duplicate={bool(prior)} revision={revision} pending_commit')
        return dict(source_id=ident, revision=revision, status=status, duplicate=bool(prior))
