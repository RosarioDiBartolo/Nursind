"""Bounded geometry-only attestation of omitted historical rotation; no OCR."""
import argparse
from collections import Counter
import json
import logging
from pathlib import Path
import re
import time

from _bootstrap import bootstrap
bootstrap()
from core.drive.logging_utils import setup_logging
from core.pipeline.fingerprints import fingerprint,file_digest
from core.tools.local_ocr_resources import read_verified_source,reverify_source_before_commit
from core.workspace import analyze_documents as analysis
from core.workspace import analysis_request_recovery as adapter
from core.workspace import orientation_binding as binding
from core.documents.pdf_sources import PDFSources
from preflight_targeted_ocr import load_scoped,geometry_guard,physical_identity,require

LOG=logging.getLogger(__name__)
SCHEMA='nursind.targeted_ocr.frame_attestation_pilot.v1'


def controls(layout,excluded):
    """Four spatially separated, non-clock lexical boxes independent of target ROI."""
    w,h=layout['width'],layout['height'];candidates={}
    for token in layout['words']:
        idx=token['word_index']; text=str(token['text']).strip()
        if idx in excluded or not re.fullmatch(r'[A-Za-zÀ-ÿ]{2,24}',text):continue
        if not isinstance(token.get('confidence'),(float,int)) or token['confidence']<85:continue
        b=binding.box(token,w,h)
        if not b:continue
        x,y=binding.centre(b);quad=(int(x>=.5),int(y>=.5))
        # Prefer far-separated controls, avoid edges that prevent clear crop.
        if not (.025<x<.975 and .025<y<.975):continue
        key=(abs(x-.5)+abs(y-.5),token['confidence'],-idx)
        if quad not in candidates or key>candidates[quad][0]:candidates[quad]=(key,token)
    return [candidates[k][1] for k in sorted(candidates)] if len(candidates)==4 else []


def contact_sheet(workspace,page,layout,tokens,out):
    import pymupdf
    from PIL import Image,ImageDraw
    source=page['integration_context']['page']
    digest=source['source_digest'];path=PDFSources(Path(workspace).resolve().parent/'sources').path(digest)
    raw=read_verified_source(path,digest)
    cells=[];records=[]
    with pymupdf.open(stream=raw,filetype='pdf') as pdf:
        p=pdf[int(source['page_no'])-1];sx=p.rect.width/layout['width'];sy=p.rect.height/layout['height']
        for token in tokens:
            b=[float(token[k]) for k in ('x0','y0','x1','y1')]
            box=pymupdf.Rect(b[0]*sx,b[1]*sy,b[2]*sx,b[3]*sy)
            pad=max(2,box.height*.45)
            clip=(pymupdf.Rect(box.x0-pad,box.y0-pad,box.x1+pad,box.y1+pad)&p.rect)
            pix=p.get_pixmap(matrix=pymupdf.Matrix(3,3),clip=clip,alpha=False)
            raw_pix=pix.samples
            image=Image.frombytes('RGB',(pix.width,pix.height),raw_pix)
            draw=ImageDraw.Draw(image)
            draw.rectangle((box.x0*3-pix.x,box.y0*3-pix.y,box.x1*3-pix.x,box.y1*3-pix.y),
                           outline='red',width=2)
            cells.append(image)
            records.append(dict(word_index=token['word_index'],layout_bbox=b,
                source_pdf_bbox=list(box),source_clip=list(clip),raster_sha256=__import__('hashlib').sha256(raw_pix).hexdigest(),
                expected_control_text=token['text']))
    reverify_source_before_commit(path,digest)
    width=max(350,max(x.width for x in cells)+20)
    height=sum(x.height+35 for x in cells)+10
    sheet=Image.new('RGB',(width,height),'white');draw=ImageDraw.Draw(sheet);y=10
    for i,(image,record) in enumerate(zip(cells,records),1):
        draw.text((10,y),f"Control {i}: {record['expected_control_text']}",fill='black')
        sheet.paste(image,(10,y+20));y+=image.height+35;image.close()
    sheet.save(out);sheet.close()
    return records


def run(runs,scope,scope_sha,source_ledger,frame_report,revision,out,max_render=4,max_screen=8):
    _,rows=load_scoped(scope,scope_sha,revision,source_ledger)
    frame=json.loads(frame_report.read_bytes()); report_id=frame.pop('id')
    require(fingerprint(frame)==report_id and frame['ledger_sha256']==scope_sha and frame['revision']==revision,
            'scoped_frame_report_changed')
    metadata={(r['lot'],r['ref']):r for r in frame['frame_screen']['records']}
    ranked=sorted((r for r,_ in rows if metadata[r['lot'],r['page_ref']]['status']=='HOLD_EXPLICIT_FRAME_MISSING'
        and metadata[r['lot'],r['page_ref']]['deskew'] in (None,0,False)),key=lambda r:(-r['gap_signals'],r['lot'],r['page_ref']))
    workspace=runs/'.workspace.sqlite';seen=set();records=[];rendered=0
    for r in ranked:
        if len(seen)>=max_screen or rendered>=max_render:break
        if r['source_digest'] in seen:continue
        seen.add(r['source_digest']);lot,ref=r['lot'],r['page_ref'];block=lot.split('/')[0]
        record=dict(lot=lot,ref=ref,source_digest=r['source_digest'],page_no=r['original_page'],
                    scoped_attestation_sha=scope_sha,publication='DIAGNOSTIC_ONLY')
        LOG.info('Frame pilot source %d/%d; rendered=%d/%d',len(seen),max_screen,rendered,max_render)
        try:
            with analysis.snapshot(workspace) as live,analysis.snapshot(analysis.block_dir(runs,block)/'analysis.sqlite') as tracedb:
                require(analysis.Workspace._revision(live)==revision,'workspace_revision_changed')
                jobs=tracedb.execute("select * from jobs where block=? and status in ('COMPLETE','COMPLETE_WITH_HOLD')",(block,)).fetchall()
                require(len(jobs)==1,'ambiguous_trace_job')
                job=jobs[0]
                tr=tracedb.execute('select * from pages where job_id=? and lot=? and ref=? and iteration_count>0',
                                   (job['job_id'],lot,ref)).fetchone()
                require(tr is not None,'trace_not_available')
                _,page,layout,ident=analysis.exact_page(live,tr,{})
                require(page['geometry']['rotation_ccw'] is None and layout.get('rotation_ccw') is None
                    and not layout.get('ocr_deskew_degrees') and ident['source_digest']==r['source_digest']
                    and int(page['integration_context']['page']['page_no'])==r['original_page']
                    and ident['layout_revision']==metadata[lot,ref]['layout_revision'],'frame_metadata_changed')
                trace,outcome=adapter.trace_evidence(tracedb,tr,job['job_id'],ident,job['policy_sha'])
                candidates=[];excluded=set()
                for request,candidate,search in adapter.atomic_requests(trace,ident):
                    strategy=adapter.decide(page,layout,request,candidate,search)
                    if strategy not in ('LOCAL_OCR','CHECK_LOCAL_INK'):continue
                    i=adapter.make_identity(lot,ref,page,ident,request,candidate,search)
                    if geometry_guard(i,layout):continue
                    excluded.update(i['word_indices'])
                    candidates.append(dict(lot=lot,ref=ref,roi_id=i['roi_id'],strategy=strategy,
                        identity=i,output_digest=outcome,request_sha256=fingerprint(request)))
                record['trace_candidates']=len(candidates)
                if not candidates:
                    record['status']='HOLD_NO_EXACT_ROI_DIAGNOSTIC'
                else:
                    # No ROI physical admission from absent rotation. Proof first.
                    proof=binding.prove(workspace,live,lot,page);rendered+=1
                    record.update(proof=proof,predecessor=ident['predecessor'],
                                  layout_revision=ident['layout_revision'],page_sha=ident['page_sha'])
                    if proof['rotation_ccw_resolved']!=0:
                        record['status']='HOLD_ORIENTATION_PROOF'
                    else:
                        selected=controls(layout,excluded)
                        if not selected:
                            record['status']='HOLD_FOUR_SEPARATED_CONTROLS_UNAVAILABLE'
                        else:
                            contact=out/(fingerprint([lot,ref])[:16]+'-controls.png')
                            require(not contact.exists(),'control_sheet_already_exists')
                            record['controls']=contact_sheet(workspace,page,layout,selected,contact)
                            record['contact_sheet']=str(contact);record['contact_sha']=file_digest(contact)
                            record['status']='HOLD_INDEPENDENT_CONTROL_ATTESTATION_PENDING'
                            record['conditional_roi_candidates']=candidates[:4]
        except (ValueError,TypeError,KeyError,OSError,RuntimeError) as exc:
            record.update(status='HOLD_EXACT_INPUT',reason=str(exc)[:160])
        records.append(record)
        receipt=dict(record);receipt['id']=fingerprint(receipt)
        path=out/(fingerprint([lot,ref])[:16]+'-frame.json')
        with path.open('xb') as f:f.write(json.dumps(receipt,ensure_ascii=False,indent=2).encode())
    result=dict(schema=SCHEMA,revision=revision,scope_ledger_sha=scope_sha,frame_report_id=report_id,
        publication='DIAGNOSTIC_ONLY',new_ocr_calls=0,render_attempts=rendered,screened=len(records),
        counts=dict(Counter(r['status'] for r in records)),records=records,
        status='HOLD_NO_OPERATIONAL_ADMISSION',limitation='No prior regional receipt verification; independent control attestation pending; no event reading or OCR.')
    result['id']=fingerprint(result)
    return result


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--runs',type=Path,default=Path('runs'))
    p.add_argument('--scope',type=Path,required=True);p.add_argument('--scope-sha',required=True)
    p.add_argument('--source-ledger',type=Path,required=True);p.add_argument('--frame-report',type=Path,required=True)
    p.add_argument('--revision',type=int,required=True);p.add_argument('--out',type=Path,required=True)
    p.add_argument('--max-render',type=int,default=4);p.add_argument('--max-screen',type=int,default=8)
    p.add_argument('--json',action='store_true');p.add_argument('--verbose',action='store_true')
    a=p.parse_args();setup_logging(verbose=a.verbose);start=time.monotonic()
    require(1<=a.max_render<=4 and a.max_render<=a.max_screen<=8,'bounded frame scope')
    require(a.out.resolve().is_relative_to((a.runs/'diagnostics').resolve()) and not a.out.exists(),'fresh diagnostic directory required')
    a.out.mkdir(parents=True)
    LOG.info('Geometry-only frame pilot start, render<=%d; zero OCR',a.max_render)
    r=run(a.runs,a.scope,a.scope_sha,a.source_ledger,a.frame_report,a.revision,a.out,a.max_render,a.max_screen)
    path=a.out/'report.json';path.write_text(json.dumps(r,ensure_ascii=False,indent=2),encoding='utf-8')
    LOG.info('Frame pilot COMPLETE | screened=%d, render attempts=%d, %.1fs | %s',r['screened'],r['render_attempts'],time.monotonic()-start,path)
    print(json.dumps(r,ensure_ascii=False) if a.json else f"Geometry-only frame pilot: {r['counts']} | {path}")


if __name__=='__main__':main()
