"""Evaluate only a frozen, completed OpenCV benchmark against independently sealed gold."""
from collections import Counter,defaultdict
from pathlib import Path
from statistics import median

from core.punch_coverage.benchmarks.coverage_acceptance import matched_boxes,box_ok
from core.punch_coverage.benchmarks.metrics import score_case,event_key,LABELS
from core.punch_coverage.benchmarks.full_ocr_pilot_cli import read,write
from core.punch_coverage.benchmarks.opencv_ocr_geometry import source_box
from core.workspace.global_parser_replay import need
from core.pipeline.progress import progress_operation

ARMS=('A','B','C','D','E')


def total_timing(result,arm):
    a=result['arms'];r=result['raster_resources'];s=result['segment_resources']
    if arm=='A':
        return dict(total=a['A']['timing']['seconds'],history=True)
    bs=a['B' if arm=='B' else 'C']['resources']
    parts=[r,s,bs]
    if arm in ('D','E'):parts.append(a['D']['resources'])
    if arm=='E':parts.append(a['E']['resources'])
    return dict(total=sum(p['wall_seconds'] for p in parts),
                detector_recognition=sum(p['wall_seconds'] for p in parts[1:]),
                cpu=sum(p['process_cpu_seconds'] for p in parts),
                peak_working_set=max((p.get('peak_working_set') or 0) for p in parts),
                parser=a[arm].get('parser_resources',{}).get('wall_seconds'))


def multiset(events):
    return Counter(event_key(e) for e in events)


def score(gold,record,events,state):
    return score_case(gold,dict(sample_id=record['sample_id'],source_digest=record['source_digest'],
        layout_revision=record['layout_revision'],events=events,functional_state=state or 'REVIEW_REQUIRED'))


def compare_true(gold,baseline,new):
    a,b,g=multiset(baseline),multiset(new),multiset(gold['events'])
    additions=b-a;complete=gold['label_status'] in ('complete_readable','nonattendance_confirmed')
    return dict(added=sum(additions.values()),correct_added=sum((additions&(g-a)).values()),
                lost_true=sum(((a&g)-(b&g)).values()),
                additions_adjudicable=sum(additions.values()) if complete else 0,
                correct_adjudicable=sum((additions&(g-a)).values()) if complete else 0)


def physical(gold,result,arm,ocr_root):
    frame=result['frame']
    if gold.get('coordinate_frame')!='pdf_render_normalized_top_left' or frame['skew']:
        return None
    h,w=frame['raster_shape'][:2]; gw,gh=gold.get('raster_dimensions',[0,0])
    if not gw or not gh:return None
    if frame['angle'] in (90,270):gw,gh=gh,gw
    if abs((w/h)/(gw/gh)-1)>.015:return None
    events=[e['bbox'] for e in gold['events'] if box_ok(e.get('bbox'))]
    freq=Counter(tuple(b) for b in events)
    events=[b for b in events if freq[tuple(b)]==1]
    omitted=[b for b in gold.get('omission_boxes',[]) if box_ok(b)]
    candidates=[v['bbox'] for v in result['arms'][arm]['word_boxes']]
    stats=dict(physical_event_boxes=len(events),recognized_word_box_hits=matched_boxes(events,candidates),
               baseline_omission_boxes=len(omitted),recognized_omission_box_hits=matched_boxes(omitted,candidates))
    if arm in ('B','C'):
        raw=read(ocr_root/result['sample_id']/(arm+'.json'))
        need(raw['id']==result['arms'][arm]['ocr_receipt'],'region_receipt_changed')
        boxes=[source_box(b,w,h,frame['angle']) for b in raw['regions']]
        stats['opencv_detection_box_hits']=matched_boxes(events,boxes)
        stats['opencv_detection_omission_hits']=matched_boxes(omitted,boxes)
    return stats


def evaluate(root,gold_path,out):
    identity=read(root/'plan.json')
    # Require predictions for all 16 cases to be frozen before opening gold.
    results={p.stem:read(p) for p in sorted((root/'receipts').glob('*.json'))}
    need(set(results)==set(identity['order']) and len(results)==16
         and all(r['benchmark_id']==identity['id'] and sid==r['sample_id']
                 for sid,r in results.items()),'prediction_scope_not_frozen')
    summaries=[read(p) for p in (root/'summaries').glob('*.json')]
    summary=next((x for x in summaries if x['pages']==16 and
        x['prediction_receipts']=={sid:r['id'] for sid,r in results.items()}),None)
    need(summary is not None,'full_prediction_summary_missing')
    gold=read(gold_path);need(gold['manifest_id']==identity['manifest_id']
         and gold['revision']==identity['revision'] and gold.get('mode')=='GOLD_ADJUDICATED',
         'gold_manifest_scope_mismatch')
    labels={r['sample_id']:r for r in gold['records']}
    rows=[];aggregates={arm:defaultdict(Counter) for arm in ARMS}
    times={arm:[] for arm in ARMS};matched_times={arm:[] for arm in ARMS}
    with progress_operation('OpenCV OCR | independent gold comparison',total=16) as op:
        for sid in identity['order']:
            result=results[sid];g=labels.get(sid);row=dict(sample_id=sid,arms={})
            if g is not None:
                need(all(g[k]==result[k] for k in ('source_digest','page_no','layout_revision'))
                     and g['label_status'] in LABELS,'gold_page_identity_mismatch')
                row['label_status']=g['label_status']
            else:row['label_status']='unknown'
            for arm in ARMS:
                v=result['arms'][arm];entry=dict(status=v['status'])
                t=total_timing(result,arm);times[arm].append(t)
                if sid in identity['preflight']:
                    if arm=='A':
                        timing=v.get('matched_direct_timing')
                        if timing:matched_times[arm].append(timing['resources']['wall_seconds'])
                    else:matched_times[arm].append(t['detector_recognition'])
                if v['status']=='COMPLETE':
                    entry['raw_events']=len(v['raw']);entry['effective_events']=len(v['effective'])
                    if g:
                        for stage in ('raw','effective'):
                            s=score(g,result,v[stage],v.get('state' if stage=='raw' else 'effective_state'))
                            d=compare_true(g,result['arms']['A'][stage],v[stage])
                            entry[stage]=dict(s,**d)
                            target=aggregates[arm][stage]
                            for k in ('expected','matched','missing','confirmed_extra','unadjudicated_extra'):
                                target[k]+=s[k]
                            if s['complete_reference']:
                                target['complete_reference_pages']+=1;target['complete_reference_matched']+=s['matched']
                            target['pages']+=1
                            target['defective_pages']+=s['defect'] is True
                            target['unknown_pages']+=s['defect'] is None
                            target.update(d)
                        expected_days={int(e['date'][-2:]) for e in g['events']}
                        observed=set(v['structure']['observed_day_numbers'])
                        entry['date_day_coverage']=dict(expected_punch_days=len(expected_days),
                                                       recognized_punch_days=len(expected_days&observed))
                        aggregates[arm]['date_day'].update(entry['date_day_coverage'])
                        localized=physical(g,result,arm,root/'ocr')
                        if localized:
                            entry['physical']=localized;aggregates[arm]['physical'].update(localized)
                    else:aggregates[arm]['status']['missing_gold']+=1
                aggregates[arm]['status'][v['status']]+=1;row['arms'][arm]=entry
            rows.append(row);op.advance()
    out_metrics={}
    for arm,a in aggregates.items():
        result={}
        for stage,c in a.items():
            result[stage]=dict(c)
            if stage in ('raw','effective'):
                result[stage].update(known_readable_recall=c['matched']/c['expected'] if c['expected'] else None,
                    precision_complete_refs_only=c['complete_reference_matched']/(c['complete_reference_matched']+c['confirmed_extra'])
                    if c['complete_reference_matched']+c['confirmed_extra'] else None)
        t=times[arm];m=matched_times[arm]
        result['timing']=dict(total_seconds=sum(x['total'] for x in t),median_seconds=median(x['total'] for x in t),
            matched_direct_median_seconds=median(m) if m else None,matched_direct_n=len(m),
            cpu_seconds=sum(x.get('cpu',0) for x in t) if arm!='A' else None,
            peak_working_set=max((x.get('peak_working_set',0) for x in t),default=0) if arm!='A' else None,
            parser_seconds=sum(x.get('parser') or 0 for x in t) if arm!='A' else None,
            historical_full_A_contention=(arm=='A'))
        result['stage_breakdown']=benchmark_breakdown(results,arm)
        out_metrics[arm]=result
    return write(out,dict(schema='nursind.opencv_before_ocr.evaluation.v1',
        prediction_summary=summary['id'],benchmark_id=identity['id'],gold_id=gold['id'],
        rows=rows,arms=out_metrics,
        limits='16 READY source clusters, historical full A time vs conditional known-orientation B–E; matched direct timing only 4; gold unknown/partial not negatives; word-box localization alone not semantic recovery',
        publication='PROPOSAL_ONLY'))

def benchmark_breakdown(results,arm):
    """Aggregate stage cost without treating actual batches as boxes or tokens."""
    totals=Counter()
    for r in results.values():
        arms=r['arms']
        if arm=='A':
            p=arms['A']['timing']
            totals['historical_full_seconds']+=p['seconds']
            totals['full_ocr_calls']+=p['calls']
            totals['ocr_area_pixels']+=p['area']
            totals['raster_seconds']+=p['phases'].get('rasterization',0.)
            totals['detector_seconds']+=p['engine_stages_seconds'].get('detection',0.)
            totals['recognizer_seconds']+=p['engine_stages_seconds'].get('recognition',0.)
        else:
            rec=arms['B' if arm=='B' else 'C']['timing']
            totals['raster_seconds']+=r['raster_resources']['wall_seconds']
            totals['segment_seconds']+=r['segment_resources']['wall_seconds']
            totals['opencv_regions']+=r['segment_boxes']
            totals['recognizer_calls']+=rec['calls']
            totals['recognizer_tensor_batches']+=rec['batches']
            totals['recognizer_seconds']+=rec['seconds']
            totals['recognizer_inference_seconds']+=rec['inference_seconds']
            totals['ocr_area_pixels']+=rec['crop_area']
            for hybrid in (('D','E') if arm=='E' else ('D',) if arm=='D' else ()):
                v=arms[hybrid]['timing']
                totals['local_detector_calls']+=v['calls']
                totals['detector_seconds']+=v['detector_seconds']
                totals['recognizer_seconds']+=v['recognizer_seconds']
                totals['recovery_seconds']+=arms[hybrid]['resources']['wall_seconds']
                totals['ocr_area_pixels']+=v['area']
                totals['fallback_accepted_words']+=v['accepted']
        v=arms[arm]
        totals['protected_missing_ids']+=len(v.get('protected_missing',[]))
        totals['protected_changed_ids']+=len(v.get('protected_changed',[]))
    return dict(totals)
