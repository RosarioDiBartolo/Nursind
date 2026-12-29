"""Join existing diagnostic indexes by immutable physical and canonical identities."""
from contextlib import closing
import gzip
import json
import sqlite3

from core.pipeline.fingerprints import fingerprint
from core.tools.review_campaign_exclusion import physical_identity
from core.tools.review_history_inventory import ReviewInventory, TABLES
from core.workspace.canonical_page_state import stored_page_state


def read(path):
    with (gzip.open if path.suffix == '.gz' else open)(path, 'rt', encoding='utf-8-sig') as f:
        return json.load(f)


def exclusions(paths, revision):
    inventory = ReviewInventory.resume(read(paths['checkpoint']))
    if inventory.revision != revision or inventory.finished != set(TABLES):
        raise ValueError('incomplete_history_scan')
    history = inventory.history
    batches = read(paths['batches'])
    if batches['remaining_unclassified'] or batches['failures'] or batches['cursor'] != batches['total']:
        raise ValueError('incomplete_batch_index')
    holds = set()
    for key, batch in batches['results'].items():
        if batch['unresolved_physical']:
            raise ValueError('unbound_batch_identity')
        for page in batch['fulfilled']:
            history.record(page, 'batch:' + key)
        holds.update(physical_identity(x) for x in batch['hold'])
    for item in read(paths['exposures'])['records']:
        if item.get('exposed_by_this_run') or item.get('exposure_started_at'):
            history.record(item, 'exposure:' + str(item['index']))
        elif item.get('reserved'):
            holds.add(physical_identity(item))
    for item in read(paths['ledger'])['records']:
        status = item['reconciliation']['eligibility']
        if status == 'REVIEWED':
            history.record(item, 'prior_ledger')
        elif status != 'POSSIBLY_UNREVIEWED_NOT_CERTIFIED':
            holds.add(physical_identity(item))
    for item in read(paths['previous_geometry']):
        if 'known_review_or_exposure' in item['hold_reasons']:
            history.record(item, 'previous_review')
    if None in holds:
        raise ValueError('unbound_hold')
    return inventory, holds


def connect(path):
    db = sqlite3.connect(path.resolve(strict=True).as_uri()+'?mode=ro', uri=True, timeout=1)
    db.execute('pragma query_only=ON')
    db.execute('BEGIN')
    return db


def geometry(path, revision, progress):
    with closing(connect(path)) as db:
        meta = dict(db.execute('select key,value from metadata'))
        if int(meta['revision']) != revision:
            raise ValueError('geometry_revision_changed')
        census = {(lot, ref): status for lot,ref,status in db.execute('select lot,ref,status from census')}
        if len(census) != int(meta['scanned']):
            raise ValueError('incomplete_geometry_census')
        counts = {}
        progress.phase('R2 | geometria salvata', total=int(meta['gaps']))
        for lot, ref, raw, count in db.execute('select lot,ref,gaps,count from candidate_pages'):
            gaps = json.loads(raw)
            if len(gaps) != count or len({g['gap_id'] for g in gaps}) != count:
                raise ValueError('geometry_count_mismatch')
            high, open_ids, digests = [], [], set()
            for g in gaps:
                evidence = g['geometry_evidence']
                digests.add(evidence['source_digest'])
                decision = evidence['disposition']
                if g['page_ref'] != ref:
                    raise ValueError('geometry_ref_mismatch')
                if g['status'] == 'OPEN' and not decision['covered']:
                    open_ids.append(g['gap_id'])
                    if decision['priority'] == 'HIGH':
                        high.append(g['gap_id'])
            counts[lot,ref] = (digests, high, open_ids)
            progress.advance(count)
        if progress.done != progress.total:
            raise ValueError('geometry_gap_count_mismatch')
    return census, counts


def selector(paths):
    with gzip.open(paths['selector'], 'rt', encoding='utf-8-sig') as f:
        rows = [json.loads(line) for line in f]
    groups = read(paths['groups'])['groups']
    seen = set()
    for group in groups:
        for i in group['lines']:
            if not 1 <= i <= len(rows) or i in seen or rows[i-1]['sha'] != group['pdf']:
                raise ValueError('group_identity_mismatch')
            seen.add(i)
    index = {(r['lot'], r['doc']+'#p'+str(r['page'])): r for r in rows}
    if len(seen) != len(rows) or len(index) != len(rows):
        raise ValueError('incomplete_selector')
    return index


def collect(paths, revision, inventory, holds, progress):
    census, counts = geometry(paths['geometry'], revision, progress)
    progress.phase('R2 | verifica partizione documentale')
    index = selector(paths)
    pages = []
    progress.phase('R2 | confronto Effective e storico per riferimento', total=len(index))
    with closing(connect(paths['snapshot'])) as db:
        if int(db.execute("select value from metadata where key='revision'").fetchone()[0]) != revision:
            raise ValueError('snapshot_revision_changed')
        for lot, ref, digest, page, status in db.execute(
                'select lot,ref,digest,page,status from canonical_review_history'):
            if status == 'REVIEWED':
                inventory.history.record(dict(lot=lot, ref=ref, source_digest=digest, original_page=page),
                                         'archive:'+fingerprint([lot,ref]))
        for lot, ref, payload in db.execute("select lot,ref,payload from explorer_projection where stage='effective'"):
            row = json.loads(payload)
            stored_page_state(row, 'effective')
            key = lot, ref
            saved = index.pop(key)
            identity = (saved['sha'], saved['page'])
            if identity != (row['source_sha256'],row['page']) or ref != row['ref']:
                raise ValueError('selector_binding_changed')
            block = {'Blocco 1':'B1','Blocco 2-input':'B2'}[lot.split('/')[0]]
            protected, hold = [], []
            if identity in inventory.history.physical or key in inventory.history.canonical:
                protected.append('HISTORY')
            if row['review_history_present'] or row['review_status'] != 'not_reviewed' or row['diagnostic_only']:
                protected.append('WORKSPACE')
            if saved['state'] == 'protected' or saved['history'] == 'REVIEWED':
                protected.append('PRIOR_SELECTOR')
            if identity in holds:
                hold.append('PRIOR_CONTEXT_OR_DISPATCH')
            if key not in census or saved['missing'] or saved['old_hold']:
                hold.append('INCOMPLETE_INPUT')
            digests, high, ids = counts.get(key, (set(), [], []))
            if digests and digests != {identity[0]}:
                hold.append('STALE_GEOMETRY')
                high, ids = [], []
            signals = sorted({g['reason'] for g in row.get('gap_evidence',[]) if g.get('reason') and
                              g.get('status') in ('OPEN','CONFLICTING')})
            calendar = {x['period'] for x in row.get('calendar',[]) if x.get('period') and x.get('explicit')}
            grid = 'lanes' in (saved['document_signals'] or []) or 'lanes' in (saved['medium_signals'] or [])
            series = fingerprint([lot, row['employee_id'], grid]) if row.get('employee_id') and grid else None
            pages.append(dict(lot=lot,ref=ref,block=block,sha=identity[0],page=identity[1],
                              aliases=saved['aliases'],events=row['events'],state=row['page_state'],
                              history_scope=row['history_scope'], protected=protected,hold=hold,
                              critical=bool(row['delivery_counts'].get('critical')),signals=signals,
                              medium=saved['medium_present'],grid=grid,series=series,
                              month=next(iter(calendar)) if len(calendar)==1 else None,
                              no_rows=census.get(key)=='HOLD_NO_VERIFIED_DATED_ROWS',
                              geometry=len(ids),high=len(high),gap_ids=ids,high_ids=high))
            progress.advance()
    if index:
        raise ValueError('missing_effective_pages')
    return pages
