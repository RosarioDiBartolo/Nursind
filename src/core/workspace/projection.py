"""Pure per-document projection; workers never access SQLite or source files."""
from collections import Counter, defaultdict
from pathlib import Path
from time import perf_counter
import json
import zlib

from core.explorer.index_projection import project_page
from core.integration.manual_period import period_status
from core.pipeline.fingerprints import code_digest, fingerprint
from core.pipeline.progress import compact_progress
from core.semantic.delivery_gaps import POLICY as DELIVERY_POLICY, page_selection
from core.semantic.event_coverage import page_coverage
from core.semantic.gap_diagnostics import classify_gaps
from core.semantic.manual_gap_review import MANUAL
from core.semantic.models import event_pairing_status
from core.semantic.page_classification import classification, closed_classification, is_classification
from core.workspace.composition import POLICY as COMPOSITION_POLICY, compose
from core.workspace.strategy_projection import strategy_counts

CORE = Path(__file__).parent.parent
PROJECTION_POLICY = fingerprint([DELIVERY_POLICY, code_digest([
    __file__, CORE/'explorer/index_projection.py', CORE/'workspace/strategy_projection.py',
    CORE/'semantic/page_calendar.py', CORE/'integration/manual_period.py'
])])
POLICY = fingerprint([COMPOSITION_POLICY, PROJECTION_POLICY])


def dump(value):
    return json.dumps(value, ensure_ascii=False, separators=(',', ':'))


def identities(document_hash, sources):
    """The order of active sources is significant for replay; inactive ones are not."""
    composition = fingerprint([COMPOSITION_POLICY, document_hash,
                               [s['id'] for s in sources if s['active']]])
    return composition, projection_identity(composition)


def projection_identity(composition):
    return fingerprint([composition,PROJECTION_POLICY])


def page_detail(page, decisions, history, coverage=None):
    coverage = page_coverage(page, decisions) if coverage is None else coverage
    period = (dict(eligible=False, reason='page_classified') if closed_classification(page)
              else period_status(page, history, coverage))
    return dict(page=page, decisions=decisions, coverage=coverage, period=period,
                ready=coverage['effective_ready'])


def project_document(lot, original, effective, decisions, sources, *, include_parsed=True):
    histories = defaultdict(list)
    by_page = defaultdict(list)
    reviewed = set()
    for source in sources:
        if not source['active']:
            continue
        if source['kind']=='history':
            histories[source['ref']].append(source['payload'])
        elif source['kind']=='review' and not is_classification(source['payload']):
            reviewed.add(source['ref'])
    for decision in decisions:
        by_page[decision['page_ref']].append(decision)
    rows, ui, ready_rows, details = [], [], [], []
    gaps = Counter()
    recovery = 0
    key=effective['document_id']
    for ordinal,page in enumerate(effective['pages'],1):
        ref=page['page_ref']
        detail=page_detail(page,by_page[ref],histories[ref])
        coverage,period=detail['coverage'],detail['period']
        item=project_page(page,key,ordinal,'effective',by_page[ref],coverage=coverage,legacy=False)
        selected=page_selection(page,classify_gaps(page,reviewed=reviewed),reviewed,coverage)
        counts=selected['counts']
        manual=classification(page)
        opened=sum(g['status']=='OPEN' for g in page['gaps'])
        gaps.update(g['status'] for g in page['gaps'])
        recovery+=bool(counts)
        details.append((lot,ref,zlib.compress(dump(detail).encode('utf-8'),level=1)))
        row=item['row']
        row.update(strategy_counts=strategy_counts(page),delivery_counts=counts,
                   events=coverage['effective_ready'],source_file_id=item['source_file_id'],
                   manual_reviewed=ref in reviewed or bool(manual),manual_classification=manual,
                   manual_closed=sum(g['status']==MANUAL for g in page['gaps']),
                   manual_remaining=sum(counts.values()) if manual else opened,
                   period_eligible=period['eligible'],
                   operational_issues=[dict(source='review',kind=k,count=n) for k,n in counts.items() if k!='ai_not_recovered'] +
                     [dict(source='review',kind=k,count=n) for k,n in selected['reasons'].items()])
        row['issues']=[i for i in row['issues'] if i['source']!='gap'] + [
            dict(source='gap',kind=k,count=n) for k,n in Counter(
                g['reason'] for g in page['gaps'] if g['status']=='OPEN' and g.get('reviewable',True)).items()]
        ui.append((lot,ref,'effective',dump(row)))
        ready_rows.extend((lot,ref,e['id'],dump(e['value'])) for e in page['entities']
                          if e['type']=='event' and event_pairing_status(e)=='READY')
        rows.append((lot,ref,coverage['effective_ready'],opened,len(selected['unrecovered']),int(period['eligible'])))
    for ordinal,page in enumerate(original['pages'] if include_parsed else (),1):
        row=project_page(page,key,ordinal,'parsed',[],legacy=False)['row']
        row.update(manual_reviewed=False,manual_closed=0,manual_remaining=sum(g['status']=='OPEN' for g in page['gaps']))
        ui.append((lot,page['page_ref'],'parsed',dump(row)))
    return dict(document=key,rows=rows,ui=ui,ready=ready_rows,details=details,
                gap_states=dict(gaps),recovery_pages=recovery)


def build_document(lot, original, parsed, sources, cached=None, include_parsed=True):
    """Recompose or regenerate projections from a verified composition identity."""
    started=perf_counter()
    if cached is None:
        with compact_progress():
            result=compose([original],parsed,sources,build_report=False)
        effective,=result['documents']
        decisions=result['decisions']
    else:
        effective,decisions=cached
    composed=perf_counter()
    result=project_document(lot,original,effective,decisions,sources,include_parsed=include_parsed)
    result['timings']=dict(composition=0 if cached is not None else composed-started,
                           projection=perf_counter()-composed)
    return result
