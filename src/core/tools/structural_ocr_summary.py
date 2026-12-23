"""Summarize B3 receipts without rerunning OCR or conflating partial coverage."""
from collections import Counter,defaultdict
from statistics import median
from core.tools.benchmark_storage import receipt


def summarize(report):
    groups=defaultdict(list)
    for row in report['rows']:
        groups[(row['strategy'],'all')].append(row)
        groups[(row['strategy'],row['stratum'])].append(row)
    output={}
    for (strategy,stratum),rows in groups.items():
        statuses=dict(Counter(r['status'] for r in rows)); observed=[r for r in rows if r['status']!='skipped'];seconds=sorted(r['seconds'] for r in observed)
        metrics={}
        for status in ('success','partial'):
            metrics[status]={}
            for name in ('clock_value','cell_clock','day_reading'):
                scored=[r['metrics'][name] for r in rows if r['status']==status and name in r.get('metrics',{})]
                n=sum(m['gold'] for m in scored); hit=sum(m['matched'] for m in scored)
                if n:metrics[status][name]={'matched':hit,'gold':n,'coverage':hit/n,'precision':None}
        output.setdefault(strategy,{})[stratum]={'statuses':statuses,'seconds_p50':median(seconds) if seconds else None,
            'seconds_p95':seconds[min(len(seconds)-1,int(.95*len(seconds)))] if seconds else None,'seconds_total':sum(seconds),
            'detector_calls':sum(r['detector_calls'] for r in observed),'recognizer_calls':sum(r['recognizer_calls'] for r in observed),
            'metrics_separated_by_execution_status':metrics,'oracle':any(r.get('oracle') for r in rows)}
    return output
