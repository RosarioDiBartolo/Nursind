"""Preregister and execute five isolated OpenCV/OCR arms on exact prior A receipts."""
from collections import Counter
from contextlib import closing
from pathlib import Path
import logging
from time import perf_counter,process_time
import cv2
import psutil

from core.pipeline.fingerprints import code_digest,fingerprint
from core.pipeline.progress import progress_operation,compact_progress
from core.punch_coverage.benchmarks.coverage_acceptance import sealed
from core.punch_coverage.benchmarks.full_ocr_pilot_plan import producer
from core.punch_coverage.benchmarks.full_ocr_pilot_cli import read,write,safe_output
from core.punch_coverage.benchmarks.full_ocr_pilot_trial import load_bound
from core.punch_coverage.benchmarks.opencv_ocr_context import (
    bind_a,render,to_layout,normalized_words,structural,parse_arm,
)
from core.punch_coverage.benchmarks.opencv_ocr_geometry import detect
from core.punch_coverage.benchmarks.opencv_ocr_arms import (
    local_engine,recognition,as_items,whole_detector,select_uncertain,fallback,adaptive_regions,
    missing_date_regions,E_BUDGET,
)
from core.workspace.global_parser_replay import need,revision,ro

SCHEMA='nursind.opencv_before_ocr.v1'
ARMS=('A','B','C','D','E')
logger=logging.getLogger(__name__)


def consumer_digest():
    here=Path(__file__)
    return code_digest([here,*[here.with_name('opencv_ocr_'+n+'.py')
                              for n in ('arms','context','geometry')]])


def prepare(workspace,pilot,cached,out):
    out=safe_output(workspace,out);plan=read(pilot/'plan.json')
    need(producer(workspace.parent,plan['records'])==plan['producer'],'original_producer_changed')
    rows=plan['records'];need(len(rows)==16 and len({r['source_digest'] for r in rows})==16,
                              'cohort_scope_mismatch')
    first=[]
    for block in ('Blocco 1','Blocco 2-input'):
        first.extend([r['sample_id'] for r in rows if r['lot'].startswith(block+'/')][:2])
    sources=[]
    with progress_operation('OpenCV OCR | preregistration',total=16) as op:
        for row in rows:
            a,c=bind_a(pilot,cached,plan,row)
            sources.append(dict(sample_id=row['sample_id'],source_digest=row['source_digest'],
                page_no=row['page_no'],layout_revision=row['layout_revision'],
                old_plan_binding=row['binding'],a_layout_id=a['id'],a_comparison_id=c['id']))
            op.advance()
    return write(out/'plan.json',dict(schema=SCHEMA,original_plan_id=plan['id'],
         revision=plan['revision'],manifest_id=plan['manifest_id'],sources=sources,
         consumer_sha=consumer_digest(),original_producer=plan['producer'],
         preflight=first,order=first+[r['sample_id'] for r in rows if r['sample_id'] not in first],
         policy='fixed 16 source-disjoint READY clusters; conditional on exact A orientation, no gold selection',
         algorithms=dict(A='cached full production RapidOCR',B='opencv+individual rec',C='opencv+actual batched rec',
                         D='C+selective detector fallback max16',E='D+independent glyph/date-lane max10')))


def metrics(call):
    process=psutil.Process()
    mem=process.memory_info();before=mem.rss
    start=perf_counter();cpu=process_time()
    value=call()
    mem=process.memory_info();after=mem.rss
    return value,dict(wall_seconds=perf_counter()-start,process_cpu_seconds=process_time()-cpu,
                      rss_before=before,rss_after=after,rss_delta=after-before,
                      peak_working_set=getattr(mem,'peak_wset',None))


def a_timings(a):
    p=next(iter(a['profile'].values()));calls=p.get('calls',[])
    phases=Counter();area=0
    for c in calls:
        area+=c.get('pixels',0)
        for k,v in c.get('engine_stages_seconds',{}).items():
            if v is not None:phases[k]+=v
    return dict(seconds=p['elapsed_seconds'],calls=len(calls),area=area,
                engine_stages_seconds=dict(phases),phases=p['phases'],
                historical_contention=True,cpu_memory_not_measured=True)


def arm_ocr(out,identity,row,arm,work):
    p=out/'ocr'/row['sample_id']/(arm+'.json')
    if p.exists():
        r=read(p);need(r['benchmark_id']==identity['id'] and r['sample_id']==row['sample_id']
                       and r['arm']==arm,'ocr_receipt_identity_changed')
        return r
    return write(p,dict(benchmark_id=identity['id'],sample_id=row['sample_id'],arm=arm,
                        source_digest=row['source_digest'],**work()))


def page_receipt(out,identity,snapshot,row,plan,a,comparison,engine,op,matched):
    sid=row['sample_id'];receipt=out/'receipts'/(sid+'.json')
    if receipt.exists():
        r=read(receipt);need(r['benchmark_id']==identity['id'] and r['sample_id']==sid,
                              'page_receipt_identity_changed');return r
    op.set_activity(sid+' | matched raster')
    (image,frame),render_stats=metrics(lambda:render(snapshot,row,plan,a))
    gray=cv2.cvtColor(image,cv2.COLOR_BGR2GRAY);h,w=gray.shape
    # Matched direct detector timing is additional to cached full A quality,
    # only on the preregistered 4; not a second full production OCR.
    matched_timing=None
    if matched:
        op.set_activity(sid+' | matched direct detector timing')
        def a_direct():
            (_,timing),stats=metrics(lambda:whole_detector(engine,image))
            return dict(timing=timing,resources=stats)
        matched_timing=arm_ocr(out,identity,row,'A_DIRECT_TIMING',a_direct)
    (boxes,limits),seg_stats=metrics(lambda:detect(gray,frame['dpi']))
    def rec_arm(grouped):
        (obs,m),res=metrics(lambda:recognition(engine,image,boxes,grouped=grouped))
        return dict(observations=obs,timing=m,resources=res,regions=boxes,limits=limits)
    op.set_activity(sid+' | B individual recognizer')
    b=arm_ocr(out,identity,row,'B',lambda:rec_arm(False))
    op.set_activity(sid+' | C batched recognizer')
    c=arm_ocr(out,identity,row,'C',lambda:rec_arm(True))
    need(b['regions']==c['regions']==boxes,'opencv_regions_changed')
    op.set_activity(sid+' | D selective conventional detector')
    def d_arm():
        regions,total=select_uncertain(c['observations'],w,h)
        (obs,m),res=metrics(lambda:fallback(engine,image,c['observations'],regions))
        return dict(observations=obs,regions=regions,uncertain_total=total,timing=m,resources=res)
    d=arm_ocr(out,identity,row,'D',d_arm)
    op.set_activity(sid+' | E adaptive bounded recovery')
    def e_arm():
        def work():
            preview=to_layout(as_items(d['observations']),row,frame,'opencv-hybrid',restore=False)
            date=missing_date_regions(preview,gray,frame['origin'],d['regions'],budget=4)
            glyph,stats=adaptive_regions(gray,frame['dpi'],d['observations'],d['regions']+date,
                                        budget=E_BUDGET-len(date))
            regions=date+glyph
            obs,m=fallback(engine,image,d['observations'],regions)
            return dict(observations=obs,regions=regions,day_regions=len(date),glyph=stats,timing=m)
        result,res=metrics(work);result['resources']=res
        return result
    e=arm_ocr(out,identity,row,'E',e_arm)
    p=comparison['pair']['fresh_parser'];a_layout=a['layout']
    arms={'A':dict(status='COMPLETE',raw=p['events'],effective=p['effective'],coverage=p['coverage'],
        protected_missing=p['protected']['missing'],protected_changed=p['protected']['changed'],
        layout_sha=fingerprint(a_layout),structure=structural(a_layout),
        word_boxes=normalized_words(a_layout,frame),timing=a_timings(a),
        parser_context=A_context(comparison),matched_direct_timing=matched_timing)}
    for arm,raw in [('B',b),('C',c),('D',d),('E',e)]:
        op.set_activity(sid+' | '+arm+' full-document parser and overlay')
        layout=to_layout(as_items(raw['observations']),row,frame,{'B':'opencv','C':'opencv',
                           'D':'opencv-hybrid','E':'opencv-adaptive'}[arm])
        value=dict(ocr_receipt=raw['id'],layout_sha=fingerprint(layout),
                   structure=structural(layout),word_boxes=normalized_words(layout,frame),
                   timing=raw['timing'],resources=raw['resources'],status='HOLD')
        if not layout['words']:
            value['reason']='no_recognized_text'
        else:
            try:
                pair,stats=metrics(lambda:parse_arm(snapshot,row,layout,plan['parser_run']))
                value.update(pair,status='COMPLETE',parser_resources=stats)
                need(pair['full_text_reframed_both_arms']==comparison['pair']['full_text_reframed_both_arms'],
                     'a_context_reframe_mismatch')
            except Exception as exc:
                logger.warning('OpenCV comparison HOLD | %s %s | %s',sid,arm,type(exc).__name__)
                value.update(status='HOLD',error_type=type(exc).__name__)
        arms[arm]=value
    need(load_bound(Path(snapshot['workspace']),row,plan['revision'])['binding']==row['binding'],
         'input_changed_during_trial')
    return write(receipt,dict(benchmark_id=identity['id'],sample_id=sid,source_digest=row['source_digest'],
        page_no=row['page_no'],layout_revision=row['layout_revision'],frame=dict(dpi=frame['dpi'],
           angle=frame['angle'],skew=frame['skew'],raster_shape=frame['raster_shape'],
           source_frame='pdf_render_normalized_top_left',conditioned_on_a_orientation=True),
        raster_resources=render_stats,segment_resources=seg_stats,segment_boxes=len(boxes),
        segment_limits=limits,arms=arms,publication='PROPOSAL_ONLY'))


def A_context(comparison):
    return dict(full_text_reframed_both_arms=comparison['pair']['full_text_reframed_both_arms'],
                fresh_input_sha=comparison['pair']['fresh_parser']['input_sha'])


def run(workspace,pilot,cached,out,max_pages=None):
    out=safe_output(workspace,out);identity=read(out/'plan.json');plan=read(pilot/'plan.json')
    need(identity['schema']==SCHEMA and identity['consumer_sha']==consumer_digest()
         and identity['original_plan_id']==plan['id'] and
         producer(workspace.parent,plan['records'])==identity['original_producer']==plan['producer'],
         'benchmark_producer_or_plan_changed')
    rows={r['sample_id']:r for r in plan['records']};src={r['sample_id']:r for r in identity['sources']}
    cv2.setNumThreads(1)
    results=[];new=0;engine=None;startup=None;start=perf_counter()
    with progress_operation('OpenCV OCR | bounded paired arms',total=len(rows)) as op:
        for sid in identity['order']:
            row=rows[sid];path=out/'receipts'/(sid+'.json')
            if path.exists():
                result=read(path);need(result['benchmark_id']==identity['id'],'page_receipt_changed')
            elif max_pages is not None and new>=max_pages:
                continue
            else:
                new+=1
                op.set_activity(sid+' | validate A identity and producer')
                a,c=bind_a(pilot,cached,plan,row)
                need(a['id']==src[sid]['a_layout_id'] and c['id']==src[sid]['a_comparison_id'],
                     'a_input_changed')
                snapshot=load_bound(workspace,row,plan['revision'])
                need(snapshot['binding']==row['binding'],'source_binding_changed')
                snapshot['workspace']=str(workspace)
                if engine is None:
                    op.set_activity('initializing local recognizer')
                    engine,startup=metrics(local_engine)
                    _,load=metrics(engine._load_rec_model);startup['recognizer_load']=load
                with compact_progress():
                    result=page_receipt(out,identity,snapshot,row,plan,a,c,engine,op,sid in identity['preflight'])
            results.append(result);op.advance()
        need(producer(workspace.parent,plan['records'])==plan['producer']
             and consumer_digest()==identity['consumer_sha'],'benchmark_producer_changed')
        with closing(ro(workspace)) as db:need(revision(db)==plan['revision'],'workspace_revision_changed')
        counts=Counter();batch=Counter()
        for result in results:
            for arm,v in result['arms'].items():counts[arm+'_'+v['status']]+=1
            batch.update(result['arms']['C']['timing'].get('batch_sizes',{}))
        status='COMPLETE' if len(results)==len(rows) and all(counts[a+'_COMPLETE']==len(rows) for a in ARMS) else 'PARTIAL'
        summary=dict(schema=SCHEMA,benchmark_id=identity['id'],pages=len(results),expected=len(rows),
                     counts=dict(counts),status=status,grouped_tensor_batch_histogram=dict(batch),
                     startup=startup,elapsed_seconds=perf_counter()-start,
                     prediction_receipts={r['sample_id']:r['id'] for r in results},
                     gold_evaluation='NOT_RUN',publication='PROPOSAL_ONLY')
        summary=write(out/'summaries'/(fingerprint(summary)+'.json'),summary)
        op.finish(status='success' if status=='COMPLETE' else 'partial',details=str(dict(counts)))
    return summary
