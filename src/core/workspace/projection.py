"""Pure per-document projection; workers never access SQLite or source files."""
from collections import Counter, defaultdict
from pathlib import Path
from time import perf_counter
import json
import zlib

from core.explorer.index_projection import project_page
from core.integration.manual_period import period_status
from core.pipeline.fingerprints import code_digest, fingerprint, file_digest
from core.pipeline.progress import compact_progress
from core.semantic.delivery_gaps import POLICY as DELIVERY_POLICY, page_selection
from core.semantic.event_coverage import page_coverage
from core.semantic.gap_diagnostics import classify_gaps
from core.semantic.manual_gap_review import MANUAL
from core.semantic.models import event_pairing_status
from core.semantic.page_classification import classification, closed_classification, is_classification
from core.semantic.page_state import PENDING
from core.workspace.composition import POLICY as COMPOSITION_POLICY, DOCUMENTARY_DATE, compose
from core.workspace.period_diagnostics import period_diagnostic
from core.workspace.strategy_projection import strategy_counts
from core.workspace import documentary_policy_compat as documentary
from core.workspace.documentary_additions import SCHEMA as DOCUMENTARY
from core.workspace.documentary_split import SPLIT
from core.workspace.parser_gap_policy_compat import (
    EXPECTED_BASE_PROJECTION, EXPECTED_COMPOSITION, LEGACY_COMPOSITION, LEGACY_PROJECTION,
)

CORE = Path(__file__).parent.parent
BASE_PROJECTION_POLICY = fingerprint([DELIVERY_POLICY, code_digest([
    __file__, CORE/'explorer/index_projection.py', CORE/'workspace/strategy_projection.py',
    CORE/'semantic/page_calendar.py', CORE/'integration/manual_period.py',
    CORE/'workspace/period_diagnostics.py', CORE/'events/extraction/attendance_period.py'
])])
COMPAT_DIGEST = file_digest(CORE/'workspace/parser_gap_policy_compat.py')
PROJECTION_POLICY = fingerprint([BASE_PROJECTION_POLICY, COMPAT_DIGEST])
PARSER_PROOF_POLICY = fingerprint([EXPECTED_COMPOSITION, fingerprint([EXPECTED_BASE_PROJECTION, COMPAT_DIGEST])])
POLICY = fingerprint([COMPOSITION_POLICY, PROJECTION_POLICY])
LEGACY_POLICY = fingerprint([LEGACY_COMPOSITION,LEGACY_PROJECTION])


def _verified_extension():
    return (PARSER_PROOF_POLICY == documentary.PREVIOUS
            and COMPOSITION_POLICY == documentary.COMPOSITION
            and fingerprint([documentary.V2_COMPOSITION, documentary.V2_PROJECTION]) == documentary.V2_POLICY
            and BASE_PROJECTION_POLICY == documentary.PROJECTION
            and PROJECTION_POLICY == documentary.FULL_PROJECTION
            and fingerprint([documentary.V1_COMPOSITION, documentary.V1_PROJECTION]) == documentary.V1_POLICY)


LEGACY_COMPATIBLE = _verified_extension()


def compatible_projection_policy(policy):
    return policy == POLICY or (
        LEGACY_COMPATIBLE and _verified_extension()
        and policy in (LEGACY_POLICY, documentary.PREVIOUS, documentary.V1_POLICY, documentary.V2_POLICY)
    )


def proof_document(manifest,key):
    # Metadata proofs do not establish a new parser run. Retaining a proof
    # history conservatively selects the new identity even after invalidation.
    node=manifest.get('scoped_parser',{}).get('documents',{}).get(key)
    while node:
        if node.get('contract')=='nursind.parser_gap_proof_metadata.v1':return True
        node=node.get('previous_scope')
    return False


def dump(value):
    return json.dumps(value, ensure_ascii=False, separators=(',', ':'))


def identities(document_hash, sources, *, proof_packets=False):
    """The order of active sources is significant for replay; inactive ones are not."""
    active = [s for s in sources if s['active']]
    schemas = {s['payload'].get('schema') for s in active if isinstance(s.get('payload'), dict)}
    current = DOCUMENTARY_DATE in schemas or not LEGACY_COMPATIBLE or not _verified_extension()
    if current:
        pair = COMPOSITION_POLICY, PROJECTION_POLICY
    elif proof_packets or SPLIT in schemas:
        pair = documentary.V2_COMPOSITION, documentary.V2_PROJECTION
    elif DOCUMENTARY in schemas:
        pair = documentary.V1_COMPOSITION, documentary.V1_PROJECTION
    else:
        pair = LEGACY_COMPOSITION, LEGACY_PROJECTION
    composition = fingerprint([pair[0], document_hash, [s['id'] for s in active]])
    return composition, fingerprint([composition, pair[1]])


def projection_identity(composition, *, proof_packets=False):
    if proof_packets and LEGACY_COMPATIBLE and _verified_extension():
        return fingerprint([composition, documentary.V2_PROJECTION])
    legacy = LEGACY_COMPATIBLE and _verified_extension() and not proof_packets
    return fingerprint([composition, LEGACY_PROJECTION if legacy else PROJECTION_POLICY])


def page_detail(page, decisions, history, coverage=None):
    coverage = page_coverage(page, decisions) if coverage is None else coverage
    period = (dict(eligible=False, reason='page_classified') if closed_classification(page)
              else period_status(page, history, coverage))
    audit = page['quality'].get('calendar_recovery') or period_diagnostic(page['integration_context'])
    if audit:
        period['calendar_diagnostic'] = audit
    return dict(page=page, decisions=decisions, coverage=coverage, period=period,
                ready=coverage['effective_ready'])


def project_document(lot, original, effective, decisions, sources, *, include_parsed=True, rows_only=False):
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
    rows, ready_rows, details = [], [], []
    gaps = Counter()
    recovery = 0
    key=effective['document_id']
    for ordinal,page in enumerate(effective['pages'],1):
        ref=page['page_ref']
        detail=page_detail(page,by_page[ref],histories[ref])
        coverage,period=detail['coverage'],detail['period']
        item=project_page(page,key,ordinal,'effective',by_page[ref],coverage=coverage,legacy=False)
        diagnostics=classify_gaps(page,reviewed=reviewed)
        selected=page_selection(page,diagnostics,reviewed,coverage)
        counts=selected['counts']
        manual=classification(page)
        opened=sum(g['status']=='OPEN' for g in page['gaps'])
        gaps.update(g['status'] for g in page['gaps'])
        recovery+=bool(counts)
        if not rows_only:
            details.append((lot,ref,zlib.compress(dump(detail).encode('utf-8'),level=1)))
        row=item['row']
        row.update(review_status=coverage['review_status'],
                   revision_statuses=sorted({r['status'] for r in page.get('entity_revisions', ())}
                                            | ({manual['status']} if manual else set())),
                   residual_gaps=[dict(reason=g['reason'],priority=diagnostics[g['gap_id']][1])
                                  for g in page['gaps'] if g['status'] in PENDING],
                   delivery_gap=bool(counts))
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
        rows.append((lot,ref,'effective',dump(row),coverage['effective_ready'],opened,
                     len(selected['unrecovered']),int(period['eligible'])))
        if not rows_only:
            ready_rows.extend((lot,ref,e['id'],dump(e['value'])) for e in page['entities']
                              if e['type']=='event' and event_pairing_status(e)=='READY')
    for ordinal,page in enumerate(original['pages'] if include_parsed else (),1):
        row=project_page(page,key,ordinal,'parsed',[],legacy=False)['row']
        row.update(manual_reviewed=False,manual_closed=0,manual_remaining=sum(g['status']=='OPEN' for g in page['gaps']))
        rows.append((lot,page['page_ref'],'parsed',dump(row),sum(row['ready_by_origin'].values()),
                     row['manual_remaining'],0,0))
    return dict(document=key,rows=rows,ready=ready_rows,details=details,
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
