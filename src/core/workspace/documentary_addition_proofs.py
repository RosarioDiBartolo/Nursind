"""Bind bounded adjudicated occurrences to current history, PDF and Effective."""
from collections import defaultdict
from contextlib import closing
import json
from pathlib import Path

from core.documents.pdf_sources import PDFSources
from core.documents.ocr_recovery_reader import source_box
from core.pipeline.fingerprints import fingerprint, file_digest
from core.workspace import global_parser_replay as replay
from core.workspace.documentary_additions import SCHEMA, OPERATION, sealed, verify, literal, validate_item
from core.workspace.page_state_storage import source_history, archive_history, history_context


def _protected(history, archive, ref, digest, number):
    """Direct reviews always veto. A lot hold requires an exact scoped proof."""
    if history.get(ref):
        return True
    if not history.get(None):
        return False
    context = history_context(history, archive, dict(ref=ref, source_sha256=digest, page=number))
    return context["history_protected"] or context["history_scope"] != "scoped_nonintersection"


def check_current(db, bundle, *, supplement=False):
    verify(bundle)
    if bundle.get('schema') != SCHEMA or replay.revision(db) != bundle['revision']:
        raise ValueError('documentary_revision_changed')
    count=bundle.get('expected_count',4)
    refs=[p['ref'] for p in bundle['pages']]
    if (type(count) is not int or not 1<=count<=64 or not refs or len(refs)!=len(set(refs))
            or len({ref.rsplit('#p',1)[0] for ref in refs})!=1
            or sum(len(p['events']) for p in bundle['pages'])!=count):
        raise ValueError('documentary_declared_scope_mismatch')
    lot = bundle['lot']; history = source_history(db,lot); archive = archive_history(db,lot)
    guards=bundle.get('duplicate_guards',[])
    if supplement and (len(refs) != 1 or guards or not bundle.get('supplement')):
        raise ValueError('supplement_scope')
    for payload in [*bundle['pages'],*guards]:
        verify(payload); ref=payload['ref']; number=payload['page']; digest=payload['source_digest']
        if _protected(history, archive, ref, digest, number):
            raise ValueError('documentary_review_history_protected')
        row=db.execute("select payload from explorer_projection where lot=? and ref=? and stage='effective'",(lot,ref)).fetchone()
        if row is None or json.loads(row[0]).get('history_scope') != 'scoped_nonintersection':
            raise ValueError('documentary_history_scope_changed')
        if archive.get(ref,())[:3] != ('SCOPED_INVENTORY_NONINTERSECTION_ONLY',digest,number):
            raise ValueError('documentary_history_binding_changed')
        row=db.execute('select payload from detail_projection where lot=? and ref=?',(lot,ref)).fetchone()
        detail=replay.unpack(row[0])
        if fingerprint(detail)!=payload['baseline_detail']:
            raise ValueError('documentary_baseline_changed')
        seen=set()
        aliases=list(db.execute("select p.lot,p.ref from pages p join documents d on d.lot=p.lot and d.id=p.doc "
            "where json_extract(d.payload,'$.source_digest')=? and p.number=? order by p.lot,p.ref",(digest,number)))
        if [list(r) for r in aliases] != payload['aliases']:
            raise ValueError('documentary_alias_scope_changed')
        if supplement:
            from core.workspace.documentary_supplement import check_prior
            check_prior(db, lot, payload, detail)
        for alias_lot,alias_ref in aliases:
            if not supplement and db.execute('select 1 from sources where lot=? and ref=? limit 1',(alias_lot,alias_ref)).fetchone():
                raise ValueError('documentary_existing_source_protected')
            alias_history = history if alias_lot == lot else source_history(db, alias_lot)
            alias_archive = archive if alias_lot == lot else archive_history(db, alias_lot)
            if _protected(alias_history, alias_archive, alias_ref, digest, number):
                raise ValueError('documentary_alias_review_protected')
            alias_row=db.execute("select payload from explorer_projection where lot=? and ref=? and stage='effective'",(alias_lot,alias_ref)).fetchone()
            if not alias_row or json.loads(alias_row[0]).get('history_scope')!='scoped_nonintersection':
                raise ValueError('documentary_alias_history_unknown')
            p=replay.unpack(db.execute('select payload from detail_projection where lot=? and ref=?',(alias_lot,alias_ref)).fetchone()[0])['page']
            seen.update(literal(e) for e in p['entities'] if e['type']=='event')
        if payload in guards and seen:
            raise ValueError('documentary_duplicate_page_already_has_events')
        for event in payload['events']:
            key=validate_item(event)
            if key in seen:
                raise ValueError('documentary_duplicate_event')
            seen.add(key)


def select_occurrences(adjudication, expected_count, document_key):
    if type(expected_count) is not int or not 1<=expected_count<=64:
        raise ValueError('documentary_declared_count_invalid')
    selected=[d for d in adjudication['decisions'] if d['status']=='VISUAL_DATE_TIME_DIRECTION_CONFIRMED'
        and (document_key is None or fingerprint([d['lot'],d['ref'].rsplit('#p',1)[0]])==document_key)]
    if (len(selected)!=expected_count or len({d['event_id'] for d in selected})!=expected_count
            or len({(d['lot'],d['ref'].rsplit('#p',1)[0]) for d in selected})!=1):
        raise ValueError('documentary_declared_scope_mismatch')
    if any(len(d['anchor']['boxes'])!=1 for d in selected): raise ValueError('documentary_anchor_ambiguous')
    return selected


def prepare(workspace, adjudication, guard, sources, *, expected_count=4, document_key=None):
    """Use only sealed adjudication + its exact preview, never infer missing facts."""
    import pymupdf
    adjudication=Path(adjudication); folder=adjudication.parent
    a=json.loads(adjudication.read_bytes()); verify(a)
    if a.get('publication')!='PROPOSAL_ONLY' or type(a.get('revision')) is not int: raise ValueError('documentary_adjudication_invalid')
    from core.workspace.documentary_pdf_transcription import TRANSCRIPTION, prepare as prepare_pdf
    if a.get('schema')==TRANSCRIPTION:
        if guard is not None:raise ValueError('documentary_transcription_has_embedded_guard')
        revision,pages,guards=prepare_pdf(workspace,a,sources,expected_count,document_key)
        bundle=sealed(dict(schema=SCHEMA,contract=fingerprint([file_digest(Path(__file__).with_name(name)) for name in (
            'documentary_addition_proofs.py','documentary_addition_admission.py','documentary_addition_storage.py',
            'documentary_pdf_transcription.py','documentary_additions.py','documentary_policy_compat.py','composition.py','projection.py')]),
            revision=revision,evidence_revision=a['revision'],preview_revision=None,expected_count=expected_count,
            document_key=document_key,lot=a['lot'],pages=pages,duplicate_guards=guards,adjudication_digest=a['digest'],
            guard_digest=None,adjudication=str(adjudication.resolve()),guard=None,sources=str(Path(sources).resolve())))
        with closing(replay.ro(Path(workspace).resolve())) as db:check_current(db,bundle)
        return bundle
    modern=a.get('schema')=='nursind.documentary_visual_batch.v1'
    if modern:
        if guard is not None: raise ValueError('documentary_batch_has_embedded_duplicate_proof')
        g=None
    else:
        g=json.loads(Path(guard).read_bytes()); verify(g)
        if (a.get('schema')!='nursind.visual_candidate_adjudication.v1'
                or g.get('schema')!='nursind.visual_candidate_duplicate_guard.v1'
                or g.get('adjudication_digest')!=a['digest'] or g['revision']!=a['revision']):
            raise ValueError('documentary_adjudication_mismatch')
    selected=select_occurrences(a,expected_count,document_key)
    approved={d['event_id']:d for d in g['results']} if g else {}
    manifest=json.loads((folder/'manifest.json').read_bytes())
    records={d['ref']:d for d in (manifest if modern else manifest['rows'])}
    preview_revision=a.get('original_preview_revision',a['revision'])
    if type(preview_revision) is not int or preview_revision>a['revision']: raise ValueError('documentary_preview_revision_invalid')
    groups=defaultdict(list)
    for d in selected: groups[d['ref']].append(d)
    pages=[]
    with closing(replay.ro(Path(workspace).resolve())) as db:
        db.execute('BEGIN')
        revision=replay.revision(db)
        if revision<a['revision']: raise ValueError('documentary_revision_changed')
        for ref,items in groups.items():
            first=items[0]; lot=first['lot']; number=int(ref.rsplit('#p',1)[1]); digest=first['source_digest']
            pdf=PDFSources(sources).resolve(digest)
            if pdf is None: raise ValueError('documentary_pdf_changed')
            record=records[ref]
            crop=folder/items[0]['visual_crop'] if modern else Path(record['file'])
            if modern and (crop.parent.resolve()!=folder.resolve() or file_digest(folder/record['image'])!=items[0]['original_image_sha256']):
                raise ValueError('documentary_visual_image_changed')
            if any(file_digest(crop)!=d['visual_crop_sha256'] for d in items):
                raise ValueError('documentary_visual_crop_changed')
            if Path(record['report']).name != record['report']: raise ValueError('documentary_report_path_invalid')
            preview=folder.parent/str(preview_revision)/record['report']
            report=json.loads(preview.read_bytes())
            if (fingerprint(report['candidate'])!=report['candidate_digest'] or report['revision']!=preview_revision
                    or report['lot']!=lot or report['source_digest']!=digest or report['document']!=ref.rsplit('#p',1)[0]
                    or report.get('publication')!='PROPOSAL_ONLY'):
                raise ValueError('documentary_candidate_changed')
            detail=replay.unpack(db.execute('select payload from detail_projection where lot=? and ref=?',(lot,ref)).fetchone()[0])
            if fingerprint(detail)!=report['baseline'][ref]: raise ValueError('documentary_evidence_baseline_changed')
            if modern and any(d['baseline_detail']!=fingerprint(detail) or d['candidate_digest']!=report['candidate_digest']
                    or d['report_file']!=record['report'] or d['physical_page']!=number
                    or d['history_scope']!='scoped_nonintersection' or d['protected'] is not False
                    or d['existing_match'] is not False or d['source_digest']!=digest for d in items):
                raise ValueError('documentary_embedded_proof_changed')
            page=next(p for p in report['candidate']['pages'] if p['page_ref']==ref)
            layout=page['integration_context']['spatial_context']
            if any(layout.get(k) for k in ('deskew','deskew_angle','ocr_deskew_degrees')): raise ValueError('documentary_frame_unverified')
            events=[]
            with pymupdf.open(pdf) as document:
                for d in items:
                    evidence=(dict(disposition='NO_EXISTING_MARK_CONFLICT',ref=d['ref'],source_digest=d['source_digest'],physical_page=d['physical_page'])
                              if modern else approved.get(d['event_id'],{}))
                    if (evidence.get('disposition')!='NO_EXISTING_MARK_CONFLICT' or evidence.get('ref')!=ref
                            or evidence.get('source_digest')!=digest or evidence.get('physical_page')!=number):
                        raise ValueError('documentary_duplicate_proof_mismatch')
                    e=next(e for e in page['entities'] if e['id']==d['event_id'])
                    if (e['anchor']!=d['anchor'] or e['value']['event_ts']!=d['ts']
                            or e['value']['event_kind']!=d['direction'] or fingerprint(layout)!=d['anchor']['layout_revision']):
                        raise ValueError('documentary_visual_event_changed')
                    boxes=d['anchor']['boxes']
                    if len(boxes)!=1: raise ValueError('documentary_anchor_ambiguous')
                    box=boxes[0]; physical=document[number-1]
                    rect,_=source_box(layout,physical,[box[0]*layout['width'],box[1]*layout['height'],box[2]*layout['width'],box[3]*layout['height']])
                    events.append(dict(timestamp=d['ts'],direction=d['direction'],candidate_event=d['event_id'],
                        adjudication_digest=a['digest'],visual_crop_sha256=d['visual_crop_sha256'],raster_sha256=d.get('raster_sha256'),visual_image_sha256=d.get('original_image_sha256'),
                        pdf_anchor=dict(coordinate_space='pdf_rendered_normalized_top_left',source_digest=digest,page=number,
                            bbox=[rect.x0/physical.rect.width,rect.y0/physical.rect.height,rect.x1/physical.rect.width,rect.y1/physical.rect.height])))
            detail=replay.unpack(db.execute('select payload from detail_projection where lot=? and ref=?',(lot,ref)).fetchone()[0])
            aliases=[list(r) for r in db.execute("select p.lot,p.ref from pages p join documents d on d.lot=p.lot and d.id=p.doc "
                "where json_extract(d.payload,'$.source_digest')=? and p.number=? order by p.lot,p.ref",(digest,number))]
            if modern and any(d['aliases']!=aliases for d in items): raise ValueError('documentary_evidence_aliases_changed')
            pages.append(sealed(dict(schema=SCHEMA,operation=OPERATION,ref=ref,page_ref=ref,page=number,source_digest=digest,
                baseline_detail=fingerprint(detail),aliases=aliases,events=events)))
        bundle=sealed(dict(schema=SCHEMA,contract=fingerprint([file_digest(Path(__file__).with_name(name)) for name in (
            'documentary_addition_proofs.py','documentary_addition_admission.py','documentary_addition_storage.py',
            'documentary_additions.py','documentary_policy_compat.py','composition.py','projection.py')]),revision=revision,evidence_revision=a['revision'],preview_revision=preview_revision,
            expected_count=expected_count,document_key=document_key,lot=selected[0]['lot'],pages=pages,
            adjudication_digest=a['digest'],guard_digest=g['digest'] if g else None,adjudication=str(adjudication.resolve()),
            guard=str(Path(guard).resolve()) if guard else None,sources=str(Path(sources).resolve())))
        check_current(db,bundle)
    return bundle
