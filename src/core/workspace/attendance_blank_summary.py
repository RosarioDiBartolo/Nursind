"""Expose sealed physical evidence without equating PDF and OCR coordinate frames."""
from contextlib import closing
import json
import math
from pathlib import Path
import sqlite3

from core.pipeline.fingerprints import file_digest, fingerprint
from core.workspace.attendance_discovery import journal_directory
from core.workspace.global_parser_replay import ro


def summary(workspace,revision,lot,ref,page):
    base=dict(status='HOLD',visible_content=None,vectors_on_white_raster=None,
              operational_state_unchanged=True,publication='PROPOSAL_ONLY',coverage_complete_claimed=False)
    root=journal_directory(workspace,revision)
    path=root/'blank-audit-v1'/'summary.json'
    if not path.is_file():return dict(base,reason='physical_audit_not_run')
    try:
        if path.is_symlink() or path.resolve()!=path or path.stat().st_size>1024*1024:
            raise ValueError('physical_audit_path_invalid')
        report=json.loads(path.read_bytes())
        identity=report['identity']
        if (identity.get('revision')!=revision or identity.get('policy')!=root.name or
                report.get('producer')!=file_digest(Path(__file__).with_name('attendance_blank_audit.py')) or
                report.get('publication')!='PROPOSAL_ONLY' or report.get('all_pages_remain_hold') is not True):
            return dict(base,reason='physical_audit_stale')
        records=report['records']
        if not isinstance(records,list) or len(records)>105:raise ValueError('physical_audit_size_invalid')
        matches=[r for r in records if r.get('page_id')==fingerprint([lot,ref])]
        if len(matches)!=1:return dict(base,reason='physical_audit_page_unavailable')
        record=matches[0]
        if record.get('receipt_sha256')!=fingerprint({k:v for k,v in record.items() if k not in ('receipt_sha256','reused')}):
            return dict(base,reason='physical_audit_receipt_changed')
        physical=page.get('page_record') or {}
        nested=(page.get('integration_context') or {}).get('page') or {}
        digest=physical.get('source_digest') or nested.get('source_digest')
        raw_number=physical.get('page_no')
        if type(raw_number) not in (int,str) or not str(raw_number).isascii() or not str(raw_number).isdigit():
            return dict(base,reason='physical_audit_source_changed')
        number=int(raw_number)
        if (record.get('source_sha256')!=digest or record.get('page')!=number or
                physical.get('source_digest') and nested.get('source_digest') and physical['source_digest']!=nested['source_digest']):
            return dict(base,reason='physical_audit_source_changed')
        with closing(ro(root/'journal.sqlite')) as db:
            meta=db.execute("select value from meta where key='identity'").fetchone()
            source=db.execute("select sha,page from source_scope where lot=? and ref=? and kind='no_text_no_image'",(lot,ref)).fetchone()
            if not meta or json.loads(meta[0])!=identity or not source or tuple(source)!=(digest,number):
                return dict(base,reason='physical_audit_scope_changed')
        frame=record.get('frame') or {}
        valid=(frame.get('coordinate_frame')=='pdf_rotated_cropbox_top_left' and frame.get('annotations_included') is True
               and frame.get('rotation_clockwise') in (0,90,180,270) and frame.get('dpi')==144)
        for dimension in ('width','height'):
            points,pixels=frame.get(dimension+'_points'),frame.get(dimension+'_pixels')
            valid=valid and isinstance(points,(int,float)) and math.isfinite(points) and points>0 and type(pixels) is int and pixels>0 and abs(pixels-points*2)<=1
        if not valid or record.get('status')!='HOLD' or record.get('coverage_complete_claimed') is not False:
            return dict(base,reason='physical_audit_frame_unverified')
        nonwhite,vectors=record.get('nonwhite_pixels'),record.get('vector_paths')
        if type(nonwhite) is not int or nonwhite<0 or type(vectors) is not int or vectors<0:
            raise ValueError('physical_audit_metrics_invalid')
        return dict(base,visible_content=nonwhite>0,vectors_on_white_raster=vectors>0 and nonwhite==0,
            classification=record['classification'],reason='physical_evidence_only_no_operational_admission',
            frame_pdf=frame,raster_sha256=record['raster_sha256'],nonwhite_pixels=nonwhite,vector_paths=vectors,
            ocr_frame_equivalence_claimed=False)
    except (OSError,ValueError,TypeError,KeyError,sqlite3.Error):
        return dict(base,reason='physical_audit_unavailable')
