"""One-page local OCR/Parse preview. Never promotes a changed Extract artifact."""
from collections import Counter, defaultdict
from contextlib import closing
from copy import deepcopy
from dataclasses import asdict, replace
from pathlib import Path
import re
import sqlite3
from threading import RLock, Thread

from core.config import load_lot_config
from core.documents.checkpoint_runtime import resolve_document
from core.documents.ocr_recovery import _recover, policy_identity
from core.documents.ocr_recovery_policy import candidates
from core.documents.ocr_recovery_reader import CellReader
from core.documents.task_workers import read_page_checkpoint, save_page
from core.documents.versioning import extraction_signature
from core.drive.io_json import write_json, load_json
from core.events.extraction.ocr_recovery_overlay import apply_overlay, load_approved
from core.events.extraction.versioning import current_parser, new_run, parser_config
from core.events.extraction.service import _process_one_document
from core.events.extraction.writers import EVENT_COLUMNS, PAGE_COLUMNS
from core.integration.catalog import catalogue_records
from core.pipeline.fingerprints import file_digest, fingerprint
from core.pipeline.steps import build_extract_documents_options
from core.pipeline.task_store import run_lease
from core.semantic.direct_parse import columns
from core.semantic.input_coverage import verify_inputs
from core.semantic.models import event_pairing_status, validate_document
from core.semantic.parsing import convert_views
from core.workspace.composition import compose
from core.workspace.protected_scoped_parser import source_rows_digest

SCHEMA = 'nursind.page_reprocess.shadow.v1'
TERMINAL = {'unchanged', 'review_required', 'hold', 'failed', 'cancelled'}
MAX_CELLS = 32


def _one(items, predicate):
    found = [item for item in items if predicate(item)]
    if len(found) != 1:
        raise ValueError('page_identity_ambiguous')
    return found[0]


def snapshot(workspace, lot, ref, expected):
    # No Workspace initializer/writer lease: all operational reads are SQLite mode=ro.
    with closing(sqlite3.connect(workspace.path.resolve().as_uri()+'?mode=ro', uri=True)) as db:
        db.row_factory = sqlite3.Row
        db.execute('BEGIN')
        if workspace._revision(db) != expected:
            raise ValueError('workspace_revision_changed')
        from core.workspace.page_state_storage import require_recovery_eligible
        require_recovery_eligible(db, lot, ref)
        key = workspace._doc(db, lot, ref)
        docs, manifest = workspace._baseline(db, lot, key)
        doc, = docs
        if fingerprint(validate_document(deepcopy(doc))) != manifest['document_hashes'][key]:
            raise ValueError('parsed_document_hash_changed')
        detail = workspace._read_page(db, lot, ref)
        sources = workspace._sources(db, lot, key)
        digest = source_rows_digest(db, lot, key)
        return dict(doc=doc, manifest=manifest, detail=detail, sources=sources, source_rows_digest=digest)


def force_page_ocr(pdf, number, options):
    """Use exactly one canonical local recognition call, including its regional OCR policy."""
    import pdfplumber
    from core.documents.ocr import recognize_page
    from core.documents.quality import score_text_quality
    if options.engine == 'rapidocr':
        from core.documents.offline_sources import require_local_models
        require_local_models()  # never download OCR models from an Inspector job
    with pdfplumber.open(pdf) as document:
        if not 1 <= number <= len(document.pages):
            raise ValueError('page_out_of_range')
        page = document.pages[number-1]
        layout = recognize_page(page, options)
        text = '\n'.join(line['text'] for line in layout['lines'])
        if not text.strip() and not layout.get('raster_blank'):
            raise ValueError('ocr_empty_page')
        words = layout['words']
        return dict(text=text, normal_text='', vertical_text=None, layout=layout,
                    metadata=dict(page_no=number, method='ocr' if text.strip() else 'blank', has_text_layer=bool(page.chars),
                                  tried_vertical=False, error=None, blank_verified=bool(layout.get('raster_blank')),
                                  ocr_reason='explicit_page_reprocess', selected_quality=score_text_quality(text),
                                  normal_quality=score_text_quality(''), ocr_confidence=round(sum(w['confidence'] for w in words)/len(words), 3) if words else None,
                                  ocr_engine=layout.get('ocr_engine'), ocr_fallback=layout.get('ocr_fallback', False)))


def rebind_verified_overlay(payload, entries, number, document):
    """Only exact historical independent approval may change the new shadow input.

    Never carry a token approval across a changed layout, even if OCR text looks alike.
    Canonical regional OCR is already part of fresh layout; new D11 rereads are proposals.
    """
    target = [e for e in entries if int(e['identity']['page_no']) == number]
    if not target:
        return payload, 0, False
    layout = _one(payload['layout']['pages'], lambda p: int(p['page_no'])==number)
    if any(e['identity']['layout_digest'] != fingerprint(layout) for e in target):
        return payload, 0, True
    result = apply_overlay(payload, target, source_doc=document)
    # Sibling entries already applied against the old raw input. The combined receipt
    # is exact only when every target entry has also matched the new raw layout.
    result['ocr_recovery_overlay'] = dict(schema=result['ocr_recovery_overlay']['schema'],
        digest=fingerprint(entries), cells=len(entries))
    return result, len(target), False


def candidate_document(root, row, payload, baseline, run, page_number, checkpoint):
    """Canonical structural parser + conversion, without publishing any generation.

    Other pages may be parsed as frozen context, never OCRed or replaced in the result.
    """
    result, events, pages, _, _ = _process_one_document(row, input_dir=str(root/'documents'),
        max_unmatched_examples_per_file=run['config']['max_unmatched_examples_per_file'],
        checkpoint_dir=checkpoint, payload_override=payload)
    if result['status'] != 'ok':
        raise ValueError('parser_document_failed')
    records = {p['page_ref']: columns(p, PAGE_COLUMNS) for p in pages}
    if len(records) != len(pages) or set(records) != {p['page_ref'] for p in baseline['pages']}:
        raise ValueError('parser_page_identity_changed')
    grouped, order = defaultdict(list), {}
    target = _one(baseline['pages'], lambda p: int(p['page_record']['page_no']) == page_number)
    offset = int(baseline['pages'][0]['page_record'].get('_semantic_order', 0))
    for ordinal, raw in enumerate(events):
        event = columns(raw, EVENT_COLUMNS)
        ref = f"{event['source_doc_json']}#p{event['source_page_no']}"
        if ref not in records or not event['event_id'] or event['event_id'] in order:
            raise ValueError('parser_event_identity_changed')
        grouped[ref].append(event)
        order[event['event_id']] = offset+ordinal
    views = catalogue_records(root, run, records, grouped,
        (dict(p.get('_evidence', {}), page_ref=p['page_ref']) for p in pages), document_payload=payload)
    parsed, = convert_views(views, order, offset)
    replacement = _one(parsed['pages'], lambda p: p['page_ref'] == target['page_ref'])
    if not replacement.get('geometry', {}).get('layout_revision'):
        raise ValueError('parser_layout_unverified')
    # Keep every sibling byte-identical; only target replacement is a proposal.
    result_doc = deepcopy(baseline)
    result_doc['pages'] = [replacement if p['page_ref'] == target['page_ref'] else p for p in result_doc['pages']]
    return validate_document(result_doc)


def _events(page):
    return {e['id']: e for e in page['entities'] if e['type']=='event' and event_pairing_status(e)=='READY'}


def _gaps(page):
    return {g['gap_id']: g for g in page['gaps'] if g.get('status')=='OPEN'}


def _count(page):
    return dict(ready=len(_events(page)), gaps=len(_gaps(page)), state=page['quality'].get('functional_state'))


def compare(base, candidate, new_effective, ref):
    old = base['detail']['page']
    old_parsed = base['detail']['parsed']
    new = _one(new_effective['documents'][0]['pages'], lambda p: p['page_ref']==ref)
    new_parsed = _one(candidate['pages'], lambda p: p['page_ref']==ref)
    old_items, new_items = _events(old), _events(new)
    def values(items):
        # Literal timestamp + direction + clock distinguishes printed 24:00 from
        # 00:00. Counters preserve physical multiplicity, not merely unique values.
        return Counter((e['value'].get('event_ts'),e['value'].get('event_kind'),e['value'].get('event_time_hhmm'))
                       for e in items.values())
    previous_values, candidate_values = values(old_items), values(new_items)
    missing = sorted(old_items.keys()-new_items.keys())
    added = sorted(new_items.keys()-old_items.keys())
    changed = sorted(k for k in old_items.keys() & new_items.keys() if fingerprint(old_items[k])!=fingerprint(new_items[k]))
    old_decisions = base['detail'].get('decisions', [])
    new_decisions = [d for d in new_effective['decisions'] if d['page_ref']==ref]
    decisions_equal = fingerprint(old_decisions)==fingerprint(new_decisions)
    revisions_equal = fingerprint(old.get('entity_revisions',[]))==fingerprint(new.get('entity_revisions',[]))
    geometry_equal = old['geometry']==new['geometry']
    same_gaps = fingerprint(_gaps(old))==fingerprint(_gaps(new))
    summary = dict(before=dict(parsed=_count(old_parsed), effective=_count(old)), after=dict(parsed=_count(new_parsed),effective=_count(new)),
        added_ready=len(added), lost_ready=len(missing), changed_ready=len(changed),
        value_added=sum((candidate_values-previous_values).values()), value_missing=sum((previous_values-candidate_values).values()),
        value_preserved=sum((previous_values & candidate_values).values()),
        prior_READY_preserved=not missing and not changed, source_rows_preserved=True,
        prior_decisions_preserved=decisions_equal, prior_revisions_preserved=revisions_equal,
        geometry_unchanged=geometry_equal, unresolved_gap_delta=len(_gaps(new))-len(_gaps(old)))
    summary['reason'] = ('protected_ready_or_sources_changed' if missing or changed or not decisions_equal or not revisions_equal else
                         'changed_extract_requires_protected_promotion' if not geometry_equal else
                         'candidate_requires_review' if (added or not same_gaps or fingerprint(old['entities'])!=fingerprint(new['entities']) or old['quality']!=new['quality']) else 'no_semantic_difference')
    status = ('hold' if summary['reason']=='protected_ready_or_sources_changed' else
              'unchanged' if summary['reason']=='no_semantic_difference' else 'review_required')
    return status, summary


class PageReprocessJobs:
    """One in-process worker, atomic status/checkpoints in a private state namespace."""
    def __init__(self, workspace, catalog, directory):
        self.workspace, self.catalog, self.directory = workspace, catalog, Path(directory)
        self.lock = RLock()
        self.running = set()

    def _folder(self, job):
        if not isinstance(job,str) or not re.fullmatch('[a-f0-9]{64}',job):
            raise ValueError('invalid_job_id')
        return self.directory/job

    def _update(self, folder, data, **changes):
        result = {**data, **changes}
        write_json(str(folder/'status.json'), result)
        return result

    def get(self, job):
        path = self._folder(job)/'status.json'
        if not path.is_file():
            raise KeyError('unknown_job')
        data = load_json(str(path))
        if data['status']=='running' and job not in self.running:
            # Never misrepresent a restarted backend as completed; same POST resumes.
            return dict(data,status='hold',error='interrupted_retry_same_request')
        return data

    def cancel(self, job):
        with self.lock:
            data = self.get(job)
            if data['status'] not in TERMINAL:
                write_json(str(self._folder(job)/'cancel.json'), {'requested': True})
                return dict(data,cancel_requested=True)
            return data

    def start(self, request):
        if set(request) != {'lot','doc','ref','page','expected_revision'} or type(request['page']) is not int or request['page']<1 or type(request['expected_revision']) is not int:
            raise ValueError('invalid_page_reprocess_request')
        lot, doc, ref, number, rev = (request[k] for k in ('lot','doc','ref','page','expected_revision'))
        if lot not in self.catalog.lots or not isinstance(doc,str) or '/' in doc or '\\' in doc or not isinstance(ref,str):
            raise ValueError('unknown_page_identity')
        root = self.catalog.lots[lot]
        base = snapshot(self.workspace, lot, ref, rev)
        previous = base['detail']['parsed']['page_record']
        if Path(previous['source_doc_json']).name != doc or int(previous['page_no']) != number or previous.get('source_mismatch'):
            raise ValueError('page_identity_changed')
        receipt = resolve_document(root, previous['source_file_id'])
        if receipt['source_sha256'] != previous['source_digest'] or Path(receipt['doc_json']).name != doc:
            raise ValueError('source_identity_changed')
        config = load_lot_config(root.parent)
        if config.paths.pipeline_root != root:
            raise ValueError('noncanonical_lot')
        options = build_extract_documents_options(config, False)
        ocr = replace(options.ocr, enabled=True, region_ocr=True, gpu=False, threads=1, inter_op_threads=1)
        settings = parser_config(config.step('extract_events').get('max_unmatched_examples_per_file',5))
        entries = load_approved(root, lot).get(previous['source_file_id'],[])
        identity = dict(request=request, source=receipt['source_sha256'], raw=file_digest(receipt['document']),
            parsed=fingerprint(base['doc']), sources=base['source_rows_digest'], overlay=fingerprint(entries),
            extraction=extraction_signature(replace(options,ocr=ocr)), ocr=asdict(ocr), policy=policy_identity(),
            parser=current_parser(), parser_config=settings, schema=SCHEMA, max_cells=MAX_CELLS)
        job = fingerprint(identity)
        folder = self._folder(job)
        with self.lock:
            if job in self.running:
                return self.get(job)
            if folder.exists() and (folder/'status.json').is_file():
                old = load_json(str(folder/'status.json'))
                if old['status'] in TERMINAL - {'failed','cancelled'}:
                    return old
                # Explicit same-request retry reuses sealed checkpoints after failure/cancellation.
                (folder/'cancel.json').unlink(missing_ok=True)
            if self.running:
                raise ValueError('page_reprocess_busy')
            folder.mkdir(parents=True,exist_ok=True)
            write_json(str(folder/'identity.json'), identity)
            state = self._update(folder, {},job_id=job,status='running',phase='queued',progress=0,publication='shadow',summary=None,error=None,proposal_ref=None)
            self.running.add(job)
            Thread(target=self._worker,args=(folder,state,identity,base,receipt,root,ocr,settings,entries),daemon=True).start()
            return state

    def _worker(self, folder, state, identity, base, receipt, root, ocr, settings, entries):
        request = identity['request']
        job, number, ref, lot = state['job_id'],request['page'],request['ref'],request['lot']
        def stop():
            return (folder/'cancel.json').exists()
        def check_cancel():
            if stop():
                raise InterruptedError('cancelled')
        try:
            with run_lease(self.directory/'worker.lock'):
                check_cancel()
                state=self._update(folder,state,phase='ocr',progress=10)
                raw=load_json(str(receipt['document']))
                if file_digest(receipt['document'])!=identity['raw'] or file_digest(receipt['pdf'])!=identity['source']:
                    raise ValueError('source_changed')
                # Verify and apply old overlays to siblings only. Target overlay's exact old
                # layout cannot be transferred to fresh OCR; preserve it in baseline/identity.
                apply_overlay(raw,entries,source_doc=receipt['doc_json'])  # verifies original target entries too
                siblings=[e for e in entries if int(e['identity']['page_no'])!=number]
                payload=apply_overlay(deepcopy(raw),siblings,source_doc=receipt['doc_json'])
                path=folder/'ocr.json'
                record=read_page_checkpoint(path)
                if record is None:
                    record=force_page_ocr(receipt['pdf'],number,ocr)
                    save_page(path,record)
                if record['layout']['page_no']!=number or record['metadata']['page_no']!=number or record['metadata'].get('error'):
                    raise ValueError('invalid_ocr_checkpoint')
                check_cancel()
                layout=record['layout']
                state=self._update(folder,state,phase='recovery',progress=45)
                selected=candidates(layout); pool={}; proposals=[]
                import pymupdf
                with pymupdf.open(receipt['pdf']) as pdf:
                    reader=None
                    for index,item in enumerate(selected[:MAX_CELLS]):
                        check_cancel()
                        checkpoint=folder/f"roi-{fingerprint(item)}.json"
                        if checkpoint.exists():
                            saved=load_json(str(checkpoint)); checksum=saved.pop('checksum',None)
                            if checksum!=fingerprint(saved) or saved['identity']!={'job':job,'layout':fingerprint(layout)}:
                                raise ValueError('roi_checkpoint_corrupt')
                            result=saved
                        else:
                            reader=reader or CellReader()
                            result=_recover(pdf[number-1],layout,[item],reader,{'job':job,'layout':fingerprint(layout)},1,pool=pool)
                            if result['status']=='complete':
                                write_json(str(checkpoint),result)
                        proposals.extend(result['results'])
                        state=self._update(folder,state,progress=45+int(30*(index+1)/max(1,min(len(selected),MAX_CELLS))))
                check_cancel()
                # Fresh page replaces old semantic input. Old target overlay is retained as a
                # protected receipt, not forcibly remapped to unverified new token coordinates.
                payload['layout']['pages']=[layout if int(p['page_no'])==number else p for p in payload['layout']['pages']]
                payload['extraction']['pages']=[record['metadata'] if int(p['page_no'])==number else p for p in payload['extraction']['pages']]
                payload,rebound,overlay_hold=rebind_verified_overlay(payload,entries,number,receipt['doc_json'])
                payload['document']['full_text']='\n'.join(line['text'] for p in payload['layout']['pages'] for line in p.get('lines',[]))
                state=self._update(folder,state,phase='parse',progress=76)
                rows=verify_inputs(root,check_files=False) or []
                row=_one(rows,lambda r: r['file_id']==receipt['file_id'])
                run=new_run(settings);run['status']='complete'
                if current_parser()!=identity['parser']:
                    raise ValueError('parser_changed')
                candidate=candidate_document(root,row,payload,base['doc'],run,number,folder/'parser-checkpoints')
                manifest=dict(base['manifest'],document_hashes={candidate['document_id']:fingerprint(candidate)})
                result=compose([candidate],manifest,base['sources'],build_report=False)
                status,summary=compare(base,candidate,result,ref)
                approved_indices = {e['word_index'] for e in entries if int(e['identity']['page_no'])==number} if rebound else set()
                unverified = sum(p['word_index'] not in approved_indices for p in proposals)
                deferred = sum(p['word_index'] not in approved_indices for p in selected[MAX_CELLS:])
                summary['regional_recovery']=dict(candidates=len(selected),attempted=len(proposals),deferred=max(0,len(selected)-MAX_CELLS),outcomes=dict(Counter(p['status'] for p in proposals)),
                    prior_approved_rebound=rebound, unverified_proposals=unverified, unresolved=unverified+deferred)
                if status=='unchanged' and unverified+deferred:
                    status='review_required';summary['reason']='unverified_regional_recovery'
                if overlay_hold:
                    status='hold';summary['reason']='prior_target_ocr_overlay_requires_rebinding'
                state=self._update(folder,state,phase='verify',progress=94)
                check_cancel()
                latest=snapshot(self.workspace,lot,ref,request['expected_revision'])
                if (fingerprint(latest['doc'])!=identity['parsed'] or latest['source_rows_digest']!=identity['sources']
                    or file_digest(receipt['document'])!=identity['raw'] or file_digest(receipt['pdf'])!=identity['source']
                    or fingerprint(load_approved(root,lot).get(receipt['file_id'],[]))!=identity['overlay']
                    or current_parser()!=identity['parser'] or policy_identity()!=identity['policy']):
                    raise ValueError('baseline_changed')
                proof = dict(schema=SCHEMA,identity=identity,run=run,candidate=candidate,raw_layout=layout,layout=_one(payload['layout']['pages'],lambda p:int(p['page_no'])==number),proposals=proposals,summary=summary,
                    effective_preview=_one(result['documents'][0]['pages'],lambda p:p['page_ref']==ref),
                    decisions=[d for d in result['decisions'] if d['page_ref']==ref])
                write_json(str(folder/'proposal.json'),{**proof,'checksum':fingerprint(proof)})
                self._update(folder,state,status=status,phase='complete',progress=100,summary=summary,proposal_ref=job)
        except InterruptedError:
            self._update(folder,state,status='cancelled',phase='cancelled',error='cancelled')
        except Exception as exc:
            # No exception text from source paths/content; no canonical changes occurred.
            error = str(exc) if isinstance(exc,ValueError) and re.fullmatch('[a-z_]+',str(exc)) else type(exc).__name__
            self._update(folder,state,status='hold' if error in {'baseline_changed','workspace_revision_changed','source_changed','parser_changed'} else 'failed',phase='stopped',error=error)
        finally:
            with self.lock:
                self.running.discard(job)
