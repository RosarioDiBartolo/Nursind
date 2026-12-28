"""Bind an independently verified PDF transcription, without inventing parser events."""
from collections import Counter
from contextlib import closing
import json
from pathlib import Path
from hashlib import sha256

from PIL import Image
from core.documents.pdf_sources import PDFSources
from core.pipeline.fingerprints import fingerprint, file_digest
from core.workspace import global_parser_replay as replay
from core.workspace.documentary_additions import SCHEMA, OPERATION, sealed, verify, validate_item

TRANSCRIPTION = 'nursind.documentary_pdf_transcription.v1'


def prepare(workspace, a, sources, expected_count, document_key):
    verification_path=Path(a['verification'])
    if file_digest(verification_path)!=a['verification_file_digest']:
        raise ValueError('documentary_pdf_verification_changed')
    evidence=json.loads(verification_path.read_bytes());verify(evidence)
    if (evidence['schema']!='nursind.weekday_pdf_visual_verification.v1'
            or evidence['publication']!='PROPOSAL_ONLY' or evidence['logical_verified_events']!=expected_count
            or not evidence['duplicate']['independently_identical_page_render']):
        raise ValueError('documentary_pdf_transcription_unverified')
    records=evidence['sources']['records']; refs={r['ref'] for r in records}
    if (len(records)!=2 or len(refs)!=2 or a['primary_ref']!=min(refs)
            or {p['ref'] for p in a['page_bindings']}!=refs
            or len({r['raster_sha256'] for r in records})!=1):
        raise ValueError('documentary_duplicate_representative_invalid')
    verified=Counter((e['timestamp'],e['direction']) for e in evidence['verified_events'])
    if (len(verified)!=expected_count or any(n!=1 for n in verified.values())
            or Counter((e['timestamp'],e['direction']) for e in a['events'])!=verified):
        raise ValueError('documentary_pdf_occurrences_changed')
    locators={(e['timestamp'],e['direction']):e for e in evidence['verified_pdf_locators']}
    if len(locators)!=expected_count:
        raise ValueError('documentary_pdf_locators_incomplete')
    for event in a['events']:
        locator=locators.get((event['timestamp'],event['direction']))
        if (locator!={k:v for k,v in event.items() if k not in ('candidate_event','adjudication_digest')}
                or event['candidate_event']!='visual:'+fingerprint(locator)):
            raise ValueError('documentary_pdf_locator_changed')
    for record in records:
        if PDFSources(sources).resolve(record['source_digest']) is None:
            raise ValueError('documentary_pdf_changed')
        with Image.open(record['image']) as image:
            if list(image.size)!=record['size'] or sha256(image.convert('RGB').tobytes()).hexdigest()!=record['raster_sha256']:
                raise ValueError('documentary_verified_render_changed')
    lot=a['lot'];primary=a['primary_ref'];doc=primary.rsplit('#p',1)[0]
    if document_key is not None and document_key!=fingerprint([lot,doc]):
        raise ValueError('documentary_transcription_document_changed')
    pages=[];guards=[]
    with closing(replay.ro(Path(workspace).resolve())) as db:
        db.execute('BEGIN');revision=replay.revision(db)
        if revision<a['revision']:raise ValueError('documentary_revision_changed')
        for binding in a['page_bindings']:
            record=next(r for r in records if r['ref']==binding['ref'])
            ref=binding['ref'];digest=record['source_digest'];number=record['page']
            if binding['source_digest']!=digest or binding['page']!=number:
                raise ValueError('documentary_transcription_source_changed')
            detail=replay.unpack(db.execute('select payload from detail_projection where lot=? and ref=?',(lot,ref)).fetchone()[0])
            if fingerprint(detail)!=binding['baseline_detail']:
                raise ValueError('documentary_baseline_changed')
            events=[]
            if ref==primary:
                for event in a['events']:
                    validate_item(event)
                    if (event['pdf_anchor']['source_digest']!=digest or event['pdf_anchor']['page']!=number
                            or event['adjudication_digest']!=evidence['digest']):
                        raise ValueError('documentary_pdf_anchor_binding_changed')
                    events.append(event)
            payload=sealed(dict(schema=SCHEMA,operation=OPERATION,ref=ref,page_ref=ref,page=number,
                source_digest=digest,baseline_detail=binding['baseline_detail'],aliases=binding['aliases'],events=events,
                duplicate_group=dict(primary_ref=primary,refs=sorted(refs),verification_digest=evidence['digest'],
                                     raster_sha256=record['raster_sha256'],single_admission=True)))
            (pages if ref==primary else guards).append(payload)
    return revision,pages,guards
