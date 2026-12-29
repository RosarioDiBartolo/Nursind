"""Bounded read-only preimages and protection checks for saved attendance readings."""
import json
from pathlib import Path

from core.pipeline.fingerprints import fingerprint
from core.workspace import global_parser_replay as replay
from core.workspace.attendance_preview import MAX_PAGES
from core.workspace.documentary_additions import verify, validate_item, SCHEMA
from core.semantic.models import entity_id
from core.workspace.page_state_storage import archive_history, history_context, source_history


def protected(db):
    seals = {}
    count = 0
    for ident, lot, ref, raw in db.execute(
            "select id,lot,ref,payload from sources where active=1 and origin='documentary_verified' order by id"):
        payload = json.loads(raw)
        verify(payload)
        ready = {i: json.loads(v) for i, v in db.execute(
            'select entity_id,payload from ready_projection where lot=? and ref=?', (lot, ref))}
        events = {}
        for item in payload['events']:
            key = entity_id(ref, 'event', [SCHEMA, item])
            value = ready.get(key, {})
            replay.need(key not in events and value.get('source_origin') == 'documentary_verified'
                        and validate_item(item) == (value['date'], value['event_time_hhmm'], value['event_kind']),
                        'documentary_preimage_changed')
            events[key] = fingerprint([item, value])
        seals[ident] = fingerprint([payload['digest'], events])
        count += len(events)
    return dict(sources=len(seals), events=count, digest=fingerprint(seals))


def snapshot(db, lot, doc, ref):
    root, raw = db.execute('select artifacts,manifest from lots where id=?', (lot,)).fetchone()
    manifest = json.loads(raw)
    numbers = {n: k for n, k in db.execute('select number,ref from pages where lot=? and doc=?', (lot, doc))}
    replay.need(1 <= len(numbers) <= MAX_PAGES and ref in numbers.values(), 'invalid_saved_scope')
    original, = replay.Workspace._baseline(None, db, lot, doc, parsed=manifest)[0]
    replay.need(fingerprint(replay.validate_document(original)) == manifest['document_hashes'][doc],
                'baseline_hash_mismatch')
    payload = replay.frozen_input(json.loads(Path(doc).read_bytes()), original)
    sources = replay.Workspace._sources(None, db, lot, doc)
    before = {k: replay.unpack(v) for k, v in db.execute(
        'select d.ref,d.payload from pages p join detail_projection d on p.lot=d.lot and p.ref=d.ref '
        'where p.lot=? and p.doc=?', (lot, doc))}
    replay.need(set(before) == set(numbers.values()) and len(before) == len(original['pages']), 'incomplete_projection')
    n = int(before[ref]['page']['page_record']['page_no'])
    sha = original['source_digest']
    replay.need(numbers[n] == ref and n-1 in numbers, 'missing_previous_page')
    aliases = [dict(row) for row in db.execute(
        "select p.lot,p.doc,p.ref,p.number from documents d join pages p on p.lot=d.lot and p.doc=d.id "
        "where json_extract(d.payload,'$.source_digest')=? and p.number in (?,?) order by p.number,p.lot,p.ref",
        (sha, n-1, n))]
    replay.need([(a['lot'], a['doc'], a['ref'], a['number']) for a in aliases] ==
                [(lot, doc, numbers[i], i) for i in (n-1, n)], 'ambiguous_physical_alias')
    records, archived = source_history(db, lot, doc), archive_history(db, lot, doc)
    for alias in aliases:
        alias.update(history_context(records, archived, dict(ref=alias['ref'], source_sha256=sha, page=alias['number'])))
    context = dict(revision=replay.revision(db), generation=manifest['generation'], lot=lot, document=doc,
                   ref=ref, previous_ref=numbers[n-1], physical_page=n, pdf_sha256=sha, aliases=aliases,
                   parsed=fingerprint(original), effective={k:fingerprint(v) for k,v in before.items()},
                   manifest=fingerprint(manifest), input_digest=fingerprint(payload), protected=protected(db),
                   sources=[dict(id=s['id'], ref=s['ref'], active=s['active'], origin=s['origin'],
                                 digest=fingerprint(s)) for s in sorted(sources, key=lambda x:x['id'])])
    return context, Path(root), original, payload, manifest, sources, before
