"""Atomic revision-bound manual edits over canonical (lot, ref) selections."""
from collections import defaultdict
from copy import deepcopy
from itertools import groupby
from core.integration.manual_period import prepare_period
from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation, compact_progress
from core.semantic.page_classification import prepare_classification, classification
from core.semantic.page_calendar import page_calendar
from core.workspace.composition import compose

SCHEMA='nursind.selection_edit.v1'
MULTI_SCHEMA='nursind.selection_edit.v2'
OPEN_STATES={'PARTIAL','AMBIGUOUS','UNRECOGNIZED','UNSUPPORTED'}
PROJECTION_BATCH_DOCUMENTS=16


class SelectionRejected(ValueError):
    def __init__(self,lot,ref,reason):
        super().__init__(reason)
        self.lot,self.ref,self.reason=lot,ref,reason


def validate_actions(ws,actions,revision):
    if type(revision) is not int or not isinstance(actions,list) or not 1<=len(actions)<=2:
        raise ValueError('Invalid atomic selection')
    normalized={}
    for item in actions:
        if not isinstance(item,dict) or item.get('kind') in normalized:raise ValueError('Duplicate or invalid action')
        kind=item.get('kind')
        if kind=='period' and set(item)=={'kind','period'}:
            if not isinstance(item['period'],str):raise ValueError('Invalid period')
        elif kind=='classification' and set(item)=={'kind','state'}:
            ws._validate_page_state(item['state'],'')
            if item['state']=='AUTO':raise ValueError('Automatic classification removal is not supported by atomic editor')
        else:raise ValueError('Unsupported selection action')
        normalized[kind]=dict(item)
    if len(normalized)==2 and normalized['classification']['state'] not in OPEN_STATES:
        raise ValueError('Period and closing classification are incompatible in atomic editor')
    return [normalized[k] for k in ('period','classification') if k in normalized]


def canonical_pages(pages):
    if not isinstance(pages,list) or not pages:raise ValueError('Invalid atomic selection')
    pairs=[]
    for item in pages:
        if not isinstance(item,dict) or set(item)!={'lot','ref'} or any(not isinstance(item[k],str) or not item[k] for k in ('lot','ref')):
            raise ValueError('Invalid page identity')
        pairs.append((item['lot'],item['ref']))
    if len(set(pairs))!=len(pairs):raise ValueError('Duplicate page identity')
    return sorted(pairs)


def _document_refs(ws,db,pairs):
    # One indexed TEMP join validates every exact pair without variable-limit
    # dependence or cross-lot raw-ref ambiguity. No persistent selection tables.
    db.execute('CREATE TEMP TABLE atomic_selection(lot TEXT,ref TEXT,PRIMARY KEY(lot,ref)) WITHOUT ROWID')
    db.executemany('INSERT INTO atomic_selection VALUES (?,?)',pairs)
    for lot in sorted({lot for lot,_ in pairs}):ws._require_projection(db,lot)
    actual=db.execute('SELECT count(*) FROM atomic_selection s JOIN pages p ON p.lot=s.lot AND p.ref=s.ref').fetchone()[0]
    if actual!=len(pairs):raise ValueError('Unknown page in atomic selection')
    rows=db.execute('SELECT p.lot,p.doc,p.ref FROM atomic_selection s JOIN pages p ON p.lot=s.lot AND p.ref=s.ref ORDER BY p.lot,p.doc,p.ref')
    for (lot,doc),items in groupby(rows,lambda row:(row[0],row[1])):
        yield lot,doc,[row[2] for row in items]


def _compose(baseline,parsed,sources):
    with compact_progress():return compose(deepcopy(baseline),parsed,sources,build_report=False)


def _plan_document(ws,db,lot,doc,refs,actions):
    baseline,parsed=ws._baseline(db,lot,doc);sources=ws._sources(db,lot,doc)
    source_ids={s['id'] for s in sources}
    originals={page['page_ref']:page for page in baseline[0]['pages']}
    by_ref=defaultdict(list)
    for source in sources:
        if source['active']:by_ref[source['ref']].append(source)
    for ref in refs:
        if any(source['kind']=='review' for source in by_ref[ref]):
            raise SelectionRejected(lot,ref,'Active review source exists; atomic editor will not replace approvals')
    before=_compose(baseline,parsed,sources);current=before;additions=[]
    # Each action phase evaluates a common per-document snapshot. Compose once
    # after staging that phase instead of recomposing for each selected page.
    for action in actions:
        pages={page['page_ref']:page for page in current['documents'][0]['pages']}
        staged=[]
        for ref in refs:
            page=pages[ref]
            try:
                if action['kind']=='period':
                    history=[s['payload'] for s in by_ref[ref] if s['kind']=='history']
                    payload=prepare_period(originals[ref],page,history,action['period']);kind='history';record='set_period'
                else:
                    payload=prepare_classification(page,action['state']);kind='review';record='classify_page'
            except ValueError as exc:
                raise SelectionRejected(lot,ref,str(exc)) from None
            source=dict(id=fingerprint([lot,ref,kind,payload]),lot=lot,ref=ref,kind=kind,origin='manual',payload=payload,active=True)
            if source['id'] in source_ids:
                raise SelectionRejected(lot,ref,'Identical source already exists; use explicit source activation')
            source_ids.add(source['id']);staged.append(source);additions.append((source,record));by_ref[ref].append(source)
        sources.extend(staged)
        current=_compose(baseline,parsed,sources)
    # Cross-page recovery can change evidence during replay. Do not publish a
    # stale classification, conflicting period or partial semantic result.
    final={page['page_ref']:page for page in current['documents'][0]['pages']}
    for ref in refs:
        for action in actions:
            page=final[ref]
            if action['kind']=='period' and action['period'] not in {i['period'] for i in page_calendar(page)}:
                raise SelectionRejected(lot,ref,'Period is not represented after atomic replay')
            if action['kind']=='classification':
                meta=classification(page)
                if not meta or meta['status']!='active' or meta['state']!=action['state']:
                    raise SelectionRejected(lot,ref,'Classification became stale during atomic replay')
    return additions,current,current['report']['ready_events']-before['report']['ready_events']


def _publish_batch(ws,db,lot,results):
    if not results:return
    ws._project(db,lot,dict(documents=[doc for r in results for doc in r['documents']],decisions=[d for r in results for d in r['decisions']]))


def _edit(ws,pairs,actions,identity,schema,expected,preview_id,apply):
    if apply and preview_id!=identity:raise ValueError('Preview identity mismatch')
    # All documents, lots and revision journal entries commit once or roll back
    # together. Stream document planning and bounded writes inside that one
    # transaction: don't retain an entire large block's composed pages in RAM.
    with ws.transaction(write=apply,interactive=apply) as db:
        ws._check(db,expected)
        totals=defaultdict(lambda:dict(pages=0,operations=0,ready_delta=0));changes=[];batch=[];batch_lot=None
        with progress_operation('Workspace | apply atomic selection' if apply else 'Workspace | preview atomic selection',total=len(pairs)) as work:
            for lot,doc,refs in _document_refs(ws,db,pairs):
                additions,result,delta=_plan_document(ws,db,lot,doc,refs,actions)
                summary=totals[lot];summary['pages']+=len(refs);summary['operations']+=len(additions);summary['ready_delta']+=delta
                if schema==SCHEMA:changes.extend(dict(ref=source['ref'],kind='period' if record=='set_period' else 'classification') for source,record in additions)
                if apply:
                    if batch_lot!=lot or len(batch)>=PROJECTION_BATCH_DOCUMENTS:
                        _publish_batch(ws,db,batch_lot,batch);batch=[];batch_lot=lot
                    for source,record in additions:
                        before_insert=db.total_changes
                        ident=ws._add_source(db,lot,source['ref'],source['kind'],'manual',source['payload'])
                        if ident!=source['id'] or db.total_changes!=before_insert+1:raise SelectionRejected(lot,source['ref'],'Atomic source identity changed or already exists')
                        ws._record(db,record,lot,ident)
                    batch.append(result)
                work.advance(len(refs))
            if apply:_publish_batch(ws,db,batch_lot,batch)
            work.finish(details=f'lots={len(totals)} pages={len(pairs)} operations={sum(v["operations"] for v in totals.values())}')
        response=dict(schema=schema,preview_id=identity,revision=ws._revision(db),pages=len(pairs),actions=actions,ready_delta=sum(v['ready_delta'] for v in totals.values()),applied=apply)
        if schema==SCHEMA:response['changes']=changes
        else:response.update(lots=[dict(lot=lot,**summary) for lot,summary in sorted(totals.items())],operations=sum(v['operations'] for v in totals.values()))
        return response


def edit_selection(ws,lot,refs,actions,*,expected,preview_id=None,apply=False):
    """Compatible v1 single-lot request; no page-count cap for manual edits."""
    if not isinstance(refs,list):raise ValueError('Invalid atomic selection')
    pairs=canonical_pages([dict(lot=lot,ref=ref) for ref in refs])
    actions=validate_actions(ws,actions,expected)
    identity=fingerprint([SCHEMA,lot,refs,actions,expected])
    return _edit(ws,pairs,actions,identity,SCHEMA,expected,preview_id,apply)


def edit_selection_pages(ws,pages,actions,*,expected,preview_id=None,apply=False):
    """v2 multi-lot contract. Pair order is canonical, not request-dependent."""
    pairs=canonical_pages(pages);actions=validate_actions(ws,actions,expected)
    identity=fingerprint([MULTI_SCHEMA,pairs,actions,expected])
    return _edit(ws,pairs,actions,identity,MULTI_SCHEMA,expected,preview_id,apply)
