"""Conservative supplement for historical channels, never an attestation of completeness."""
from collections import Counter
from contextlib import closing
import json
from pathlib import Path
import zlib

from core.pipeline.fingerprints import file_digest, fingerprint
from core.tools.review_campaign_exclusion import physical_identity
from core.tools.review_history_inventory import _manifest_page
from core.tools.review_pilot_inputs import connect, read


def supplement(plan, batches, runs, progress):
    if fingerprint(plan) != batches['plan_sha']:
        raise ValueError('receipt_plan_changed')
    records = [x for x in plan['pending_sources'] if x['channel'] != 'distributed_review']
    progress.phase('R1 | archivi locali e contesti storici', total=len(records))
    hits, manual, caches, references = set(), {}, {}, []
    counts, artifacts = Counter(), []
    for item in records:
        path = Path(item['path']).resolve()
        if not path.is_relative_to(runs.resolve()):
            raise ValueError('archive_outside_runs')
        if item['channel'] == 'diagnostic_exposures':
            counts['diagnostic_families_unattested'] += 1
            progress.advance()
            continue
        if not path.is_file() or path.stat().st_size != item['bytes']:
            raise ValueError('archive_missing_or_changed')
        digest = file_digest(path)
        lot = path.parents[1].relative_to(runs.resolve()).as_posix()
        if path.name == 'revisions.sqlite':
            caches[lot] = path
            counts['context_caches'] += 1
        elif path.name == 'queue.sqlite':
            with closing(connect(path)) as db:
                for batch, state in db.execute('select batch_id,state from batches'):
                    counts['queue_'+state] += 1
                    if batch not in batches['results']:
                        counts['unlinked_queue_rows'] += 1
        elif path.name == 'manual_page_reviews.json':
            for ref, decisions in read(path).items():
                manual[lot,ref] = fingerprint(decisions)
        elif path.name in ('history.json', 'ai-observations.json'):
            data = read(path)
            for record in data if isinstance(data,list) else data['pages']:
                page = _manifest_page(record)
                key = physical_identity(page)
                if key:
                    hits.add(key)
                    if page.get('revision'):
                        references.append((lot, page['revision'], key))
                else:
                    counts['unbound_readings'] += 1
                counts['reading_rows'] += 1
        else:
            raise ValueError('unknown_archive_channel')
        if digest != file_digest(path):
            raise ValueError('archive_changed')
        artifacts.append(dict(channel=item['channel'], sha256=digest))
        progress.advance()
    counts['manual_records'] = len(manual)
    # Offered context is not evidence of exposure. Check only revisions with
    # an independent receipt. An unmatched revision never certifies clearance.
    holds = set()
    progress.phase('R1 | revisioni attestate dalle letture', total=len(references))
    for lot in sorted({name for name,_,_ in references}):
        rows = [(rev,key) for name,rev,key in references if name == lot]
        if lot not in caches:
            counts['no_cached_revision'] += len(rows)
            progress.advance(len(rows))
            continue
        with closing(connect(caches[lot])) as db:
            for rev, key in rows:
                context = db.execute('select payload from revisions where revision=?',(rev,)).fetchone()
                if context:
                    prior = physical_identity(_manifest_page(json.loads(zlib.decompress(context[0]))['page']))
                    if prior and prior != key:
                        holds.add(prior)
                    counts['same_revision' if key == prior else 'context_conflict'] += 1
                else:
                    counts['no_cached_revision'] += 1
                progress.advance()
    return dict(counts=dict(counts), artifacts=artifacts, reviewed=sorted(hits),
                context_hold=sorted(holds-hits), manual_refs=sorted(manual),
                publication='DIAGNOSTIC_ONLY', inventory_complete=False)
