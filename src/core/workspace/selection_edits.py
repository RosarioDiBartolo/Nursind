"""Atomic, preview-bound selection edits using existing semantic validators."""
from collections import defaultdict
from copy import deepcopy
from core.integration.manual_period import prepare_period
from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation
from core.semantic.page_classification import prepare_classification
from core.workspace.composition import compose

SCHEMA='nursind.selection_edit.v1'
OPEN_STATES={'PARTIAL','AMBIGUOUS','UNRECOGNIZED','UNSUPPORTED'}


def validate_request(ws,lot,refs,actions,revision):
    if (type(revision) is not int or not isinstance(lot,str) or not lot or not isinstance(refs,list)
            or not 1<=len(refs)<=100 or any(not isinstance(ref,str) or not ref for ref in refs) or len(set(refs))!=len(refs)
            or not isinstance(actions,list) or not 1<=len(actions)<=2):raise ValueError('Invalid atomic selection')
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
    ordered=[normalized[k] for k in ('period','classification') if k in normalized]
    return ordered,fingerprint([SCHEMA,lot,refs,ordered,revision])


def plan(ws,db,lot,refs,actions):
    docs=defaultdict(list)
    for ref in refs:docs[ws._doc(db,lot,ref)].append(ref)
    plans=[];changes=[]
    with progress_operation('Workspace | preview atomic selection',total=len(refs)) as work:
        for doc,local_refs in docs.items():
            baseline,parsed=ws._baseline(db,lot,doc);sources=ws._sources(db,lot,doc)
            before=compose(deepcopy(baseline),parsed,sources,build_report=False)
            current=before;additions=[]
            for ref in local_refs:
                if any(s['ref']==ref and s['active'] and s['kind']=='review' for s in sources):
                    raise ValueError('Active review source exists; atomic editor will not replace approvals')
                for action in actions:
                    page=ws._page(current,ref)
                    if action['kind']=='period':
                        original=ws._page({'documents':baseline},ref)
                        history=[s['payload'] for s in sources if s['ref']==ref and s['active'] and s['kind']=='history']
                        payload=prepare_period(original,page,history,action['period']);kind='history';record='set_period'
                    else:
                        payload=prepare_classification(page,action['state']);kind='review';record='classify_page'
                    source=dict(id=fingerprint([lot,ref,kind,payload]),lot=lot,ref=ref,kind=kind,origin='manual',payload=payload,active=True)
                    sources=[*sources,source];additions.append((source,record));changes.append(dict(ref=ref,kind=action['kind']))
                    current=compose(deepcopy(baseline),parsed,sources,build_report=False)
                work.advance()
            plans.append((doc,additions,current,before['report']['ready_events'],current['report']['ready_events']))
        work.finish(details=f'pages={len(refs)} actions={len(changes)}')
    return plans,changes


def edit_selection(ws,lot,refs,actions,*,expected,preview_id=None,apply=False):
    actions,identity=validate_request(ws,lot,refs,actions,expected)
    if apply and preview_id!=identity:raise ValueError('Preview identity mismatch')
    # Preview is genuinely read-only. Apply recomputes the same semantic plan
    # under the revision CAS and publishes every source/projection atomically.
    with ws.transaction(write=apply,interactive=apply) as db:
        ws._check(db,expected);ws._require_projection(db,lot)
        plans,changes=plan(ws,db,lot,refs,actions)
        delta=sum(after-before for _,_,_,before,after in plans)
        if apply:
            with progress_operation('Workspace | apply atomic selection',total=len(plans)) as work:
                for doc,additions,result,_,_ in plans:
                    for source,record in additions:
                        ident=ws._add_source(db,lot,source['ref'],source['kind'],'manual',source['payload'])
                        if ident!=source['id']:raise ValueError('Atomic source identity changed')
                        ws._record(db,record,lot,ident)
                    ws._project(db,lot,result);work.advance()
                work.finish(details=f'documents={len(plans)} operations={len(changes)}')
        return dict(schema=SCHEMA,preview_id=identity,revision=ws._revision(db),pages=len(refs),actions=actions,changes=changes,ready_delta=delta,applied=apply)
