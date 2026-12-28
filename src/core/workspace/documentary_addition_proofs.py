"""Bind four adjudicated occurrences to current history, PDF and Effective."""
from collections import defaultdict
from contextlib import closing
import json
from pathlib import Path

from core.documents.pdf_sources import PDFSources
from core.documents.ocr_recovery_reader import source_box
from core.pipeline.fingerprints import fingerprint, file_digest
from core.workspace import global_parser_replay as replay
from core.workspace.documentary_additions import SCHEMA, OPERATION, sealed, verify, literal, validate_item
from core.workspace.page_state_storage import source_history, archive_history


def check_current(db, bundle):
    verify(bundle)
    if bundle.get('schema') != SCHEMA or replay.revision(db) != bundle['revision']:
        raise ValueError('documentary_revision_changed')
    if len(bundle['pages']) != 2 or sum(len(p['events']) for p in bundle['pages']) != 4:
        raise ValueError('documentary_requires_exact_four_occurrences')
    lot = bundle['lot']; history = source_history(db,lot); archive = archive_history(db,lot)
    for payload in bundle['pages']:
        verify(payload); ref=payload['ref']; number=payload['page']; digest=payload['source_digest']
        if history.get(None) or history.get(ref):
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
        for alias_lot,alias_ref in aliases:
            if db.execute('select 1 from sources where lot=? and ref=? limit 1',(alias_lot,alias_ref)).fetchone():
                raise ValueError('documentary_existing_source_protected')
            alias_history=source_history(db,alias_lot)
            if alias_history.get(None) or alias_history.get(alias_ref):
                raise ValueError('documentary_alias_review_protected')
            alias_row=db.execute("select payload from explorer_projection where lot=? and ref=? and stage='effective'",(alias_lot,alias_ref)).fetchone()
            if not alias_row or json.loads(alias_row[0]).get('history_scope')!='scoped_nonintersection':
                raise ValueError('documentary_alias_history_unknown')
            p=replay.unpack(db.execute('select payload from detail_projection where lot=? and ref=?',(alias_lot,alias_ref)).fetchone()[0])['page']
            seen.update(literal(e) for e in p['entities'] if e['type']=='event')
        for event in payload['events']:
            key=validate_item(event)
            if key in seen:
                raise ValueError('documentary_duplicate_event')
            seen.add(key)


def prepare(workspace, adjudication, guard, sources):
    """Use only sealed adjudication + its exact preview, never infer missing facts."""
    import pymupdf
    adjudication=Path(adjudication); folder=adjudication.parent
    a=json.loads(adjudication.read_bytes()); g=json.loads(Path(guard).read_bytes())
    verify(a); verify(g)
    if (a.get('schema')!='nursind.visual_candidate_adjudication.v1'
            or g.get('schema')!='nursind.visual_candidate_duplicate_guard.v1'
            or g.get('adjudication_digest')!=a['digest'] or g['revision']!=a['revision']):
        raise ValueError('documentary_adjudication_mismatch')
    selected=[d for d in a['decisions'] if d['status']=='VISUAL_DATE_TIME_DIRECTION_CONFIRMED']
    if len(selected)!=4 or len({d['lot'] for d in selected})!=1 or len({d['ref'] for d in selected})!=2:
        raise ValueError('documentary_requires_exact_four_occurrences')
    approved={d['event_id']:d for d in g['results']}
    manifest=json.loads((folder/'manifest.json').read_bytes())
    records={d['ref']:d for d in manifest['rows']}
    groups=defaultdict(list)
    for d in selected: groups[d['ref']].append(d)
    pages=[]
    with closing(replay.ro(Path(workspace).resolve())) as db:
        db.execute('BEGIN')
        if replay.revision(db)!=a['revision']: raise ValueError('documentary_revision_changed')
        for ref,items in groups.items():
            first=items[0]; lot=first['lot']; number=int(ref.rsplit('#p',1)[1]); digest=first['source_digest']
            pdf=PDFSources(sources).resolve(digest)
            if pdf is None: raise ValueError('documentary_pdf_changed')
            record=records[ref]
            if any(file_digest(record['file'])!=d['visual_crop_sha256'] for d in items):
                raise ValueError('documentary_visual_crop_changed')
            if Path(record['report']).name != record['report']: raise ValueError('documentary_report_path_invalid')
            preview=folder.parent/str(a['revision'])/record['report']
            report=json.loads(preview.read_bytes())
            if fingerprint(report['candidate'])!=report['candidate_digest']: raise ValueError('documentary_candidate_changed')
            page=next(p for p in report['candidate']['pages'] if p['page_ref']==ref)
            layout=page['integration_context']['spatial_context']
            if any(layout.get(k) for k in ('deskew','deskew_angle','ocr_deskew_degrees')): raise ValueError('documentary_frame_unverified')
            events=[]
            with pymupdf.open(pdf) as document:
                for d in items:
                    evidence=approved.get(d['event_id'],{})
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
                        adjudication_digest=a['digest'],visual_crop_sha256=d['visual_crop_sha256'],raster_sha256=d['raster_sha256'],
                        pdf_anchor=dict(coordinate_space='pdf_rendered_normalized_top_left',source_digest=digest,page=number,
                            bbox=[rect.x0/physical.rect.width,rect.y0/physical.rect.height,rect.x1/physical.rect.width,rect.y1/physical.rect.height])))
            detail=replay.unpack(db.execute('select payload from detail_projection where lot=? and ref=?',(lot,ref)).fetchone()[0])
            aliases=[list(r) for r in db.execute("select p.lot,p.ref from pages p join documents d on d.lot=p.lot and d.id=p.doc "
                "where json_extract(d.payload,'$.source_digest')=? and p.number=? order by p.lot,p.ref",(digest,number))]
            pages.append(sealed(dict(schema=SCHEMA,operation=OPERATION,ref=ref,page_ref=ref,page=number,source_digest=digest,
                baseline_detail=fingerprint(detail),aliases=aliases,events=events)))
        bundle=sealed(dict(schema=SCHEMA,contract=fingerprint([file_digest(Path(__file__).with_name(name)) for name in (
            'documentary_addition_proofs.py','documentary_addition_admission.py','documentary_addition_storage.py',
            'documentary_additions.py','documentary_policy_compat.py','composition.py','projection.py')]),revision=a['revision'],lot=selected[0]['lot'],pages=pages,
            adjudication_digest=a['digest'],guard_digest=g['digest'],adjudication=str(adjudication.resolve()),
            guard=str(Path(guard).resolve()),sources=str(Path(sources).resolve())))
        check_current(db,bundle)
    return bundle
