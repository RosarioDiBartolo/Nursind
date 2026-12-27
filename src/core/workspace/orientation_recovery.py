"""Bounded local OCR after exact historical omitted-zero coordinate proof."""
from collections import Counter
from contextlib import closing
import json
from pathlib import Path
from time import monotonic

import pymupdf

from core.documents import ocr_recovery_reader
from core.documents.pdf_sources import PDFSources
from core.pipeline.fingerprints import file_digest, fingerprint
from core.pipeline.task_store import run_lease
from core.workspace.expected_punch_gaps import producer, snapshot_revision
from core.workspace.geometry_recovery import need, page_from, predecessor, read_db, seal, verify, write
from core.workspace.orientation_binding import local_plan, literal_proposal, prove, policy as orientation_policy, verified_render_layout

SCHEMA = 'nursind.orientation_recovery_pilot.v1'
MAX_FRESH = 4


def policy():
    return fingerprint([SCHEMA, orientation_policy(), file_digest(Path(__file__)), file_digest(Path(ocr_recovery_reader.__file__))])


def load(path, sha):
    need(file_digest(path) == sha, 'orientation_input_seal_changed')
    return verify(json.loads(Path(path).read_bytes()))


def build(workspace, cache, cache_sha, census, census_sha, triage, triage_sha, selection, selection_sha, old_batch, old_sha, revision):
    selected = load(selection, selection_sha)
    old = load(old_batch, old_sha)
    high = load(triage, triage_sha)
    need(old['schema'] == 'nursind.orientation_binding_batch.v1' and old['selection_sha256'] == selection_sha and
         old['census_sha256'] == census_sha and old['high_triage_sha256'] == triage_sha, 'orientation_batch_inputs_changed')
    need(selected['schema'] == 'nursind.orientation_high_selection.v1' and 0 < len(selected['results']) <= MAX_FRESH,
         'orientation_pilot_scope')
    need(file_digest(cache) == cache_sha and file_digest(census) == census_sha, 'orientation_index_seal_changed')
    previous = {(r['lot'], r['ref']): r for r in old['records']}
    rows = {fingerprint(r): r for r in high['records']}
    result = []
    holds = []
    with closing(read_db(workspace)) as db, closing(read_db(cache)) as index, closing(read_db(census)) as history:
        db.execute('BEGIN')
        need(snapshot_revision(db) == revision and revision >= old['workspace_revision'], 'orientation_workspace_revision')
        md = dict(index.execute('SELECT key,value FROM metadata'))
        need(md['producer'] == producer() and md['revision'] == str(revision), 'orientation_cache_stale')
        changes = list(db.execute('SELECT revision,lot FROM changes WHERE revision>? AND revision<=? ORDER BY revision',
                                  (old['workspace_revision'], revision)))
        need(len(changes) == revision - old['workspace_revision'] and
             all(n == old['workspace_revision'] + k + 1 and lot for k, (n, lot) in enumerate(changes)),
             'orientation_unknown_rebind_scope')
        changed = {lot for _, lot in changes}
        for target in selected['results']:
            lot, ref = target['lot'], target['ref']
            token = target['triage_row_sha256']
            if lot in changed:
                holds.append(dict(lot=lot, ref=ref, status='HOLD_CHANGED_LOT'))
                continue
            prior = previous[(lot, ref)]
            prior_tasks = [t for t in verify(prior['roi_plan'])['tasks']
                           if t['status'] == 'queued_high_rotation_bound' and t['high_triage_sha256'] == token]
            need(len(prior_tasks) == 1, 'orientation_prior_exact_task_missing')
            page = page_from(db, lot, ref)
            if fingerprint(page) != prior_tasks[0]['identity']['effective_sha256']:
                holds.append(dict(lot=lot, ref=ref, status='HOLD_CHANGED_PAGE'))
                continue
            proof = prove(workspace, db, lot, page)
            need(proof == verify(prior['proof']), 'orientation_proof_changed')
            row = index.execute('SELECT page_sha,gaps FROM candidate_pages WHERE lot=? AND ref=?', (lot, ref)).fetchone()
            historic = history.execute('SELECT record FROM page_results WHERE lot=? AND ref=?', (lot, ref)).fetchone()
            need(row and historic and row[0] == fingerprint(page), 'orientation_candidate_changed')
            plan = local_plan(workspace, db, lot, page, proof, json.loads(row[1]), json.loads(historic[0]), high_records=[rows[token]])
            task = [t for t in plan['tasks'] if t['task_id'] == prior_tasks[0]['task_id']]
            need(task == prior_tasks and not task[0]['prior_token_receipts'], 'orientation_task_changed_or_prior_read')
            result.append(dict(task=task[0], orientation=proof, predecessor=predecessor(db, lot, ref)))
    with closing(read_db(workspace)) as db:
        need(snapshot_revision(db) == revision, 'orientation_revision_changed')
    need(len(result) + len(holds) == len(selected['results']) and len({r['task']['identity']['source_digest'] for r in result}) == len(result),
         'orientation_scope_duplicate')
    return seal(dict(schema=SCHEMA, policy=policy(), workspace_revision=revision, historical_batch_sha256=old_sha,
                     selection_sha256=selection_sha, cache_sha256=cache_sha, census_sha256=census_sha, triage_sha256=triage_sha,
                     records=result, holds=holds, publication='none'))


def one(region, workspace, db, reader):
    task = region['task']
    i = task['identity']
    page = page_from(db, i['lot'], i['ref'])
    need(fingerprint(page) == i['effective_sha256'] and predecessor(db, i['lot'], i['ref']) == region['predecessor'],
         'orientation_predecessor_changed')
    layout = verified_render_layout(workspace, db, i['lot'], page, region['orientation'])
    store = PDFSources(Path(workspace).resolve().parent/'sources')
    pdf = store.resolve(i['source_digest'])
    need(pdf is not None, 'orientation_pdf_missing')
    with pymupdf.open(pdf) as doc:
        page_pdf = doc[i['page_no'] - 1]
        clip, angle = ocr_recovery_reader.source_box(layout, page_pdf, i['bbox'])
        need(angle == 0, 'orientation_derived_zero_missing')
        readings = reader(page_pdf, layout, i['bbox'])
    need(store.resolve(i['source_digest']) == pdf, 'orientation_pdf_changed')
    need(len(readings) == 2 and {r['variant'] for r in readings} == {'raw', 'contrast'}, 'orientation_incomplete_readings')
    return seal(dict(schema=SCHEMA, policy=policy(), region=region, source_pdf_clip=list(clip),
                     result=literal_proposal(task, readings), publication='none'))


def execute(workspace, plan, out, *, reader=None):
    verify(plan)
    need(plan['schema'] == SCHEMA and plan['policy'] == policy() and len(plan['records']) <= MAX_FRESH, 'orientation_pilot_plan')
    reader = reader or ocr_recovery_reader.CellReader()
    counts = Counter()
    entries = []
    start = monotonic()
    with run_lease(out/'orientation-recovery.lock'):
        for region in plan['records']:
            tid = region['task']['task_id']
            path = out/'regions'/(tid+'.json')
            with closing(read_db(workspace)) as db:
                db.execute('BEGIN')
                need(snapshot_revision(db) == plan['workspace_revision'], 'orientation_workspace_changed')
                i = region['task']['identity']
                need(fingerprint(page_from(db,i['lot'],i['ref'])) == i['effective_sha256'] and
                     predecessor(db,i['lot'],i['ref']) == region['predecessor'], 'orientation_predecessor_changed')
                if path.exists():
                    receipt = verify(json.loads(path.read_bytes()))
                    need(receipt['region'] == region and receipt['policy'] == policy(), 'orientation_checkpoint_changed')
                    counts['reused_checkpoint'] += 1
                else:
                    receipt = one(region, workspace, db, reader)
                    write(path, receipt)
                    counts['new_reads'] += 1
            counts['suggested_events' if receipt['result']['suggested_event'] else 'unresolved'] += 1
            entries.append(dict(task_id=tid, checksum=receipt['checksum'], path=str(path.relative_to(out))))
        with closing(read_db(workspace)) as db:
            need(snapshot_revision(db) == plan['workspace_revision'], 'orientation_workspace_changed_after_checkpoint')
        report = seal(dict(schema=SCHEMA, plan_sha256=plan['checksum'], workspace_revision=plan['workspace_revision'],
                           counts=dict(counts), regions=entries, holds=plan['holds'], seconds=round(monotonic()-start,3), publication='none'))
        write(out/'report.json', report)
    return report
