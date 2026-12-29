"""Bounded automatic rule for two split exits. No trust in caller-supplied flags."""
import json

from core.pipeline.fingerprints import fingerprint
from core.workspace.documentary_additions import ORIGIN, sealed, verify
from core.workspace.documentary_split import SPLIT
from core.workspace.global_parser_replay import revision, unpack

RULE = 'nursind.automatic_split.v1'
# Independent, versioned catalog roots. No qualified production catalogs yet.
# Neither the candidate nor a CLI argument can add a root.
HISTORY_ROOTS = frozenset()
VISUAL_ROOTS = frozenset()


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def local(db, request):
    p = request['packet']
    lot, ref = request['lot'], p['ref']
    require(type(request['revision']) is int and revision(db) == request['revision'], 'revision_changed')
    key = lot, ref
    identity = p['source_digest'], p['page']
    aliases = [list(row) for row in db.execute(
        "select p.lot,p.ref from pages p join documents d on d.lot=p.lot and p.doc=d.id "
        "where json_extract(d.payload,'$.source_digest')=? and p.number=?", identity)]
    require(aliases == p['aliases'] == [[lot, ref]] and ref == p['page_ref'], 'alias_changed')
    historical = [list(row) for row in db.execute(
        'select lot,ref from canonical_review_history where digest=? and page=?', identity)]
    require(historical == aliases, 'archive_alias_changed')
    archive = list(db.execute('select status,digest,page,reasons from canonical_review_history '
                              'where lot=? and ref=?', key))
    require(len(archive) == 1 and tuple(archive[0][:3]) ==
            ('SCOPED_INVENTORY_NONINTERSECTION_ONLY', *identity)
            and json.loads(archive[0][3]) == [], 'archive_protected')
    require(not db.execute('select 1 from detached_sources where lot=? or instr(payload,?) '
                           'or instr(payload,?) limit 1', (lot, ref, identity[0])).fetchone(), 'detached')
    sources = list(db.execute('select id,kind,origin,active,payload from sources where lot=? and ref=?', key))
    require(len(sources) == 1, 'source_scope_changed')
    sid, kind, origin, active, raw = sources[0]
    prior = json.loads(raw)
    verify(prior)
    require((kind, origin, active) == ('history', ORIGIN, 1)
            and [sid, prior['digest']] == p['prior'] and len(prior['events']) == 6
            and sid == fingerprint([lot, ref, kind, prior]), 'prior_changed')
    detail = unpack(db.execute('select payload from detail_projection where lot=? and ref=?', key).fetchone()[0])
    require(fingerprint(detail) == p['baseline_detail'], 'preimage_changed')
    row = json.loads(db.execute("select payload from explorer_projection where lot=? and ref=? "
                                "and stage='effective'", key).fetchone()[0])
    require(row.get('history_scope') == 'scoped_nonintersection' and not row.get('manual_reviewed')
            and not row.get('ai_reviewed') and row.get('page_state') == 'REVIEW_REQUIRED', 'state_protected')
    return detail['page']


def timeline(db, end):
    rows = [list(row) for row in db.execute('select * from changes where revision>3505 order by revision')]
    require(end >= 3505 and [r[0] for r in rows] == list(range(3506, end + 1)), 'incomplete_timeline')
    return fingerprint(rows)


def inventory(db):
    detached = [list(row) for row in db.execute('select * from detached_sources order by id,generation')]
    return fingerprint(detached)


def distinct_positions(before, additions):
    boxes = [e['documentary_evidence']['pdf_anchor']['bbox']
             for e in before['entities'] if e['type'] == 'event']
    require(len(boxes) == 6, 'existing_occurrence_scope')
    for event in additions:
        x, y, right, bottom = event['pdf_anchor']['bbox']
        require(all(max(x, a) >= min(right, c) or max(y, b) >= min(bottom, d)
                    for a, b, c, d in boxes), 'position_conflict')
        boxes.append([x, y, right, bottom])


def validate(db, request):
    verify(request)
    p = request['packet']
    verify(p)
    before = local(db, request)
    chain = timeline(db, request['revision'])
    require('trial_only' not in request and 'trial_only' not in p, 'trial_only')
    require(not db.execute('select 1 from sources where (lot<>? or ref<>?) and instr(payload,?) limit 1',
                           (request['lot'], p['ref'], p['ref'])).fetchone(), 'source_reference_overlap')
    require(request['schema'] == RULE and p['schema'] == SPLIT and len(p['events']) == 2,
            'unsupported_rule')
    distinct_positions(before, p['events'])
    history, visual = request['history'], request['visual']
    verify(history)
    verify(visual)
    binding = [RULE, request['lot'], p['ref'], p['source_digest'], p['page'], p['digest']]
    require(history['digest'] in HISTORY_ROOTS and history['scope'] == binding
            and history['interval'] == [3505, request['revision']] and history['timeline'] == chain
            and history['detached'] == inventory(db)
            and history['unresolved'] == [] and history['intersections'] == []
            and history['catalog'] == 'COMPLETE_INCLUDING_EXTERNAL', 'history_unverified')
    require(visual['digest'] in VISUAL_ROOTS and visual['scope'] == binding
            and visual['decision'] == 'INDEPENDENT_PDF_CONFIRMED'
            and visual['occurrences'] == [fingerprint(e) for e in p['events']]
            and visual['gap_proofs'] == fingerprint(p['proofs']), 'visual_unverified')
    # Only the disposable replay representation is marked trial. It cannot
    # itself be supplied to this rule, including on subsequent runs.
    return sealed({**{k: v for k, v in p.items() if k != 'digest'}, 'trial_only': True})


def delta(before, after, packet):
    events = before['entities']
    require(fingerprint(after['entities'][:len(events)]) == fingerprint(events) and len(after['entities']) == len(events)+2
            and [e['documentary_evidence'] for e in after['entities'][len(events):]] == packet['events'],
            'event_loss_or_duplicate')
    old = {g['gap_id']: g for g in before['gaps']}
    new = {g['gap_id']: g for g in after['gaps']}
    proofs = {g['gap_id']: g for g in packet['proofs']}
    require(old.keys() == new.keys() and len(old) == len(before['gaps']) == len(after['gaps'])
            and len(proofs) == len(packet['proofs']) == 5 and proofs.keys() <= old.keys(), 'gap_scope')
    for key, gap in old.items():
        expected = gap
        if key in proofs:
            require(gap['status'] == 'OPEN', 'gap_already_closed')
            expected = dict(gap, status='COVERED', resolution_origin=ORIGIN, resolution_method=SPLIT,
                            resolved_by=proofs[key]['resolved_by'], documentary_packet=packet['digest'])
        require(fingerprint(new[key]) == fingerprint(expected), 'gap_delta')
    return sorted(proofs)
