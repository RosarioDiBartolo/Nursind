"""Bounded physical evidence for no-text/no-image pages; never clear their HOLD."""
from collections import Counter
from contextlib import closing
import hashlib
import json
from pathlib import Path

import numpy as np
import pymupdf

from core.documents.pdf_sources import PDFSources
from core.drive.io_json import write_json
from core.pipeline.fingerprints import file_digest, fingerprint
from core.pipeline.progress import progress_operation
from core.workspace.global_parser_replay import ro, unpack


def inspect_page(page, dpi=144):
    """Measure the rendered PDF frame, including annotations; no text is retained."""
    scale=dpi/72
    if page.rect.width*scale*page.rect.height*scale > 20_000_000:
        raise ValueError('raster_pixel_budget')
    pix=page.get_pixmap(matrix=pymupdf.Matrix(scale,scale),colorspace=pymupdf.csGRAY,alpha=False,annots=True)
    gray=np.frombuffer(pix.samples,dtype=np.uint8)
    nonwhite=int(np.count_nonzero(gray<255))
    ink=int(np.count_nonzero(gray<250))
    text_chars=len(page.get_text('text').strip())
    vectors=len(page.get_drawings())
    annotations=sum(1 for _ in page.annots() or ())
    widgets=sum(1 for _ in page.widgets() or ())
    return dict(classification='VECTOR_TEXT_OR_ANNOTATIONS' if text_chars or vectors or annotations or widgets else
                'VISIBLE_CONTENT' if nonwhite else 'WHITE_RASTER',
        raster_status='VISIBLE_PIXELS' if nonwhite else 'ALL_PIXELS_WHITE',
        nonwhite_pixels=nonwhite,ink_pixels_below_250=ink,pixels=len(gray),native_chars=text_chars,
        vector_paths=vectors,annotations=annotations,widgets=widgets,images=len(page.get_image_info()),
        raster_sha256=hashlib.sha256(pix.samples).hexdigest(),
        frame=dict(coordinate_frame='pdf_rotated_cropbox_top_left',rotation_clockwise=page.rotation,
            width_points=page.rect.width,height_points=page.rect.height,cropbox=list(page.cropbox),
            mediabox=list(page.mediabox),width_pixels=pix.width,height_pixels=pix.height,dpi=dpi,
            annotations_included=True,renderer=pymupdf.VersionBind))


def audit(journal,sources,visual,output,*,expected_revision,expected_policy):
    journal,output=Path(journal).resolve(),Path(output).resolve()
    if output==journal.parent:
        raise ValueError('blank_audit_requires_separate_output_directory')
    producer=file_digest(Path(__file__))
    with progress_operation(f'Attendance physical audit | revision={expected_revision} | no OCR') as progress:
        progress.phase('Attendance physical audit | pin source scope and existing raster census')
        with closing(ro(journal)) as index:
            identity=json.loads(index.execute("select value from meta where key='identity'").fetchone()[0])
            if identity['revision']!=expected_revision or identity['policy']!=expected_policy:
                raise ValueError('blank_audit_snapshot_mismatch')
            scope=index.execute("select value from meta where key='source_scope_audit'").fetchone()
            if not scope or json.loads(scope[0])['identity']!=identity:
                raise ValueError('blank_audit_scope_unverified')
            selected=list(index.execute("select lot,ref,sha,page from source_scope where kind='no_text_no_image' order by sha,page"))
        if not selected or len(selected)>105:
            raise ValueError('blank_audit_scope_outside_bounded_105')
        output.mkdir(parents=True,exist_ok=True)
        destination=output/'summary.json'
        previous=json.loads(destination.read_bytes()) if destination.is_file() else {}
        cached={r['page_id']:r for r in previous.get('records',[])} if previous.get('identity')==identity and previous.get('producer')==producer else {}
        counts=Counter(selected=len(selected),reused=0,rendered=0,failed=0,held=len(selected))
        records=[]
        store=PDFSources(sources)
        current_sha,current_pdf=None,None
        progress.phase('Attendance physical audit | verify sources and bounded raster frames',total=len(selected))
        try:
            with closing(ro(Path(visual))) as old:
                for item in selected:
                    key=fingerprint([item['lot'],item['ref']])
                    record=dict(page_id=key,source_sha256=item['sha'],page=item['page'],status='HOLD',
                        reason='physical_evidence_only_no_operational_admission',coverage_complete_claimed=False)
                    prior=old.execute('select payload from pages where lot=? and ref=?',(item['lot'],item['ref'])).fetchone()
                    evidence=unpack(prior[0]) if prior else {}
                    bound=evidence.get('identity') or {}
                    matching=bound.get('source_digest')==item['sha'] and bound.get('page_no')==item['page']
                    record['existing_census']=dict(identity_matches=matching,frame_bound=evidence.get('frame_bound') is True,
                        raster_status=evidence.get('raster_status'),raster_sha256=evidence.get('raster_sha256'),
                        frame={k:bound.get(k) for k in ('width','height','rotation_ccw','coordinate_frame')},
                        reuse_reason='identity_unbound' if not matching else 'frame_unbound' if evidence.get('frame_bound') is not True else 'blank_or_content_requires_physical_verification')
                    counts['existing_identity_matches']+=int(matching)
                    counts['existing_frame_bound']+=int(evidence.get('frame_bound') is True)
                    try:
                        if current_sha!=item['sha']:
                            if current_pdf:current_pdf.close()
                            current_pdf=None;current_sha=None
                            path=store.resolve(item['sha'])
                            if path is None:raise ValueError('source_unavailable_or_hash_mismatch')
                            current_pdf=pymupdf.open(path);current_sha=item['sha']
                        page=current_pdf[item['page']-1]
                        saved=cached.get(key)
                        if saved and saved.get('receipt_sha256')==fingerprint({k:v for k,v in saved.items() if k not in ('receipt_sha256','reused')}) and saved.get('source_sha256')==item['sha'] and saved.get('page')==item['page'] and saved.get('frame') and saved.get('classification')!='RENDER_FAILURE':
                            record=dict(saved,reused=True);counts['reused']+=1
                        else:
                            record.update(inspect_page(page));record['reused']=False;counts['rendered']+=1
                        counts[record['classification']]+=1
                    except (ValueError,RuntimeError,IndexError,OSError) as exc:
                        record.update(classification='RENDER_FAILURE',error=type(exc).__name__)
                        counts['failed']+=1
                    record['receipt_sha256']=fingerprint({k:v for k,v in record.items() if k not in ('receipt_sha256','reused')})
                    records.append(record)
                    progress.advance()
        finally:
            if current_pdf:current_pdf.close()
        result=dict(identity=identity,producer=producer,status='PARTIAL' if counts['failed'] else 'COMPLETE',
            publication='PROPOSAL_ONLY',all_pages_remain_hold=True,coverage_complete_claimed=False,
            visual_census=str(Path(visual)),counts=dict(counts),records=records,
            limits=['WHITE_RASTER is a 144dpi observation, not an attestation of document completeness.',
                    'No OCR, LIVE updates, event admission or review-history changes.'])
        progress.phase('Attendance physical audit | publish separate evidence',total=1)
        write_json(str(destination),result)
        progress.advance()
        progress.finish(status='partial' if counts['failed'] else 'success',details=f'{dict(counts)} pending=0 report={destination}')
        return result,destination
