"""Compare only matching successful cases, with independent optional labels."""
from collections import Counter
from datetime import datetime
import re

from core.drive.io_json import load_json
from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation
from core.tools.benchmark_dataset import SCHEMA as DATASET, REFERENCE
from core.tools.benchmark_experiment import SCHEMA as EXPERIMENT
from core.tools.benchmark_quality import attribute_event_errors
from core.tools.benchmark_storage import location, receipt, reserve, seal


def _values(values, field):
    if not isinstance(values,list):
        raise ValueError('Labels and results must be lists or null')
    if field=='clocks':
        if any(not isinstance(v,str) or not re.fullmatch(r'(?:[01]\d|2[0-3]):[0-5]\d|24:00',v) for v in values):
            raise ValueError('Invalid clock label')
        return Counter(values)
    result = []
    for v in values:
        if not isinstance(v,dict) or v.get('direction') not in ('E','U') or not isinstance(v.get('timestamp'),str):
            raise ValueError('Invalid event label')
        date = datetime.strptime(v['timestamp'],'%Y-%m-%d %H:%M')
        if date.strftime('%Y-%m-%d %H:%M') != v['timestamp']:
            raise ValueError('Event timestamp must be YYYY-MM-DD HH:MM')
        result.append((v['timestamp'],v['direction']))
    return Counter(result)


def _score(actual, truth):
    return Counter(correct=sum((actual&truth).values()),false_positive=sum((actual-truth).values()),missing=sum((truth-actual).values()))


def _metrics(score, labelled):
    tp,fp,fn = (score[k] for k in ('correct','false_positive','missing'))
    return dict(correct=tp,false_positive=fp,missing=fn,labelled_pages=labelled,
                precision=tp/(tp+fp) if tp+fp else None,recall=tp/(tp+fn) if tp+fn else None)


def compare(root,dataset_name,baseline,candidate):
    dataset = location(root,'datasets',dataset_name)
    data = receipt(dataset/'manifest.json',DATASET)
    before = receipt(location(root,'experiments',dataset_name,baseline)/'result.json',EXPERIMENT)
    after = receipt(location(root,'experiments',dataset_name,candidate)/'result.json',EXPERIMENT)
    if before['dataset']!=data['identity'] or after['dataset']!=data['identity'] or before['component']!=after['component']:
        raise ValueError('Experiments must use the same frozen dataset and component')
    labels = load_json(str(dataset/'reference.json'))
    if labels['schema']!=REFERENCE or labels['dataset']!=data['identity'] or not isinstance(labels.get('labels'),dict):
        raise ValueError('Reference belongs to a different dataset')
    ids = {p['case_id'] for d in data['documents'] for p in d['pages']}
    metadata = {p['case_id']:p for d in data['documents'] for p in d['pages']}
    if not set(labels['labels'])<=ids or set(before['cases'])!=ids or set(after['cases'])!=ids:
        raise ValueError('Case identities do not match dataset')
    field='clocks' if before['component']=='ocr' else 'events'
    # Validate labels before reserving a report; missing/empty annotations differ.
    if any(not isinstance(v,dict) for v in labels['labels'].values()):
        raise ValueError('Each case label must be an object')
    truth={k:_values(v[field],field) for k,v in labels['labels'].items() if v.get(field) is not None}
    # Keep historical comparison receipts; the revised metric contract gets
    # its own content-addressed report without invalidating either experiment.
    identity=fingerprint(['quality-metrics-v2',before['identity'],after['identity'],labels])
    folder=location(root,'comparisons',dataset_name,identity)
    if folder.exists():
        with progress_operation(f'Benchmark compare | {baseline} -> {candidate} | cache') as progress:
            existing=receipt(folder/'report.json','nursind.benchmark.comparison.v1')
            progress.finish(status=existing['status'],details=f'reused=1 compared={existing["compared"]} report={folder / "report.json"}')
        return dict(status=existing['status'],compared=existing['compared'],labelled=existing['labelled'],report=str(folder/'report.json'))
    reserve(folder)
    with progress_operation(f'Benchmark compare | {baseline} -> {candidate}',total=len(ids)) as progress:
        details, left, right, changed = {}, Counter(), Counter(), Counter()
        attributed = {'baseline':Counter(),'candidate':Counter()}
        gaps = {'baseline':Counter(),'candidate':Counter()}
        empty = Counter()
        by_kind,by_parser={},{}
        labelled=0
        for case in sorted(ids):
            a,b=before['cases'][case],after['cases'][case]
            if a['status']!='success' or b['status']!='success':
                details[case]=dict(status='unavailable',baseline=a['status'],candidate=b['status'])
                changed['unavailable']+=1
                verdict='unavailable'
            else:
                x,y=_values(a[field],field),_values(b[field],field)
                item=dict(status='compared',added=sum((y-x).values()),removed=sum((x-y).values()),unchanged=sum((x&y).values()),
                          added_values=sorted((y-x).elements()),removed_values=sorted((x-y).elements()))
                if field=='events':
                    item.update(baseline_state=a['state'],candidate_state=b['state'],baseline_gaps=a['gaps'],candidate_gaps=b['gaps'])
                    gaps['baseline'].update(a['gaps']); gaps['candidate'].update(b['gaps'])
                    empty['baseline']+=int(not x); empty['candidate']+=int(not y)
                if case in truth:
                    sa,sb=_score(x,truth[case]),_score(y,truth[case]); left.update(sa);right.update(sb);labelled+=1
                    item.update(baseline_score=dict(sa),candidate_score=dict(sb))
                    if field=='events':
                        ea,eb=attribute_event_errors(x,truth[case]),attribute_event_errors(y,truth[case])
                        attributed['baseline'].update(ea); attributed['candidate'].update(eb)
                        item.update(baseline_event_errors=dict(ea),candidate_event_errors=dict(eb))
                    improved=sb['missing']<=sa['missing'] and sb['false_positive']<=sa['false_positive']
                    worse=sb['missing']>=sa['missing'] and sb['false_positive']>=sa['false_positive']
                    verdict='unchanged' if sa==sb else 'improved' if improved else 'regressed' if worse else 'mixed'
                else:
                    verdict='unlabelled_changed' if x!=y else 'unlabelled_unchanged'
                item['verdict']=verdict;changed[verdict]+=1;details[case]=item
            for field_name,buckets in [('kind',by_kind),('parser',by_parser)]:
                buckets.setdefault(metadata[case].get(field_name) or 'unknown',Counter())[verdict]+=1
            progress.advance()
        compared=len(ids)-changed['unavailable']
        status='failed' if not compared else 'partial' if changed['unavailable'] or data['status']!='success' else 'success'
        timings={side:{stage:sum(d.get(stage,0) for d in experiment['timings'].values())
                 for stage in ('extract_documents','extract_worker_seconds','parse_documents')} for side,experiment in [('baseline',before),('candidate',after)]}
        performance = {side: {'execution': exp.get('execution'), 'ocr_profile': exp.get('ocr_profile')}
                       for side, exp in [('baseline',before),('candidate',after)]}
        execution_a,execution_b = before.get('execution') or {},after.get('execution') or {}
        # A speed ratio must never conflate old whole-PDF scope with selected pages.
        scope_keys = ('extraction_scope','pages_planned','pages_extracted','parser_pages')
        same_scope = bool(execution_a.get('extraction_scope') and execution_b.get('extraction_scope') and
                          all(execution_a.get(k)==execution_b.get(k) for k in scope_keys))
        performance['comparable_scope'] = same_scope
        if not same_scope:
            performance['scope_warning'] = 'Different or unrecorded execution scopes; do not compare throughput or timing as an OCR speedup.'
        if labelled and same_scope:
            for side, score in [('baseline',left),('candidate',right)]:
                seconds = (performance[side]['execution'] or {}).get('wall_seconds')
                performance[side]['correct_per_minute'] = score['correct']*60/seconds if seconds else None
        quality = None
        if field=='events':
            documents_empty=Counter()
            for doc in data['documents']:
                cases=[p['case_id'] for p in doc['pages']]
                if cases and all(details[c]['status']=='compared' for c in cases):
                    documents_empty['baseline']+=int(not any(before['cases'][c]['events'] for c in cases))
                    documents_empty['candidate']+=int(not any(after['cases'][c]['events'] for c in cases))
            quality=dict(event_errors={k:dict(v) for k,v in attributed.items()} if labelled else None,
                         residual_gaps={k:dict(v) for k,v in gaps.items()},pages_without_events=dict(empty),
                         documents_without_events_in_selected_pages=dict(documents_empty))
        seal(folder/'report.json',dict(schema='nursind.benchmark.comparison.v1',status=status,dataset=data['identity'],
            component=before['component'],baseline=before['identity'],candidate=after['identity'],reference=fingerprint(labels),
            compared=compared,labelled=labelled,expected_labels=len(truth),verdicts=dict(changed),
            metrics=dict(baseline=_metrics(left,labelled),candidate=_metrics(right,labelled)) if labelled else None,
            quality=quality,verdicts_by_layout_kind={k:dict(v) for k,v in by_kind.items()},
            verdicts_by_parser={k:dict(v) for k,v in by_parser.items()},
            timings=timings,performance=performance,cases=details))
        progress.finish(status=status,details=f'compared={compared}/{len(ids)} labelled={labelled} report={folder / "report.json"}')
    return dict(status=status,compared=compared,labelled=labelled,report=str(folder/'report.json'))
