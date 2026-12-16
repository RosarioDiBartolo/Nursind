"""Delivery/count snapshots of the same production composition as Explorer."""
from pathlib import Path
from tempfile import TemporaryDirectory
from datetime import datetime
import json
from shutil import copyfile
from uuid import uuid4

from core.semantic.models import event_pairing_status
from core.semantic.gap_summary import summarize
from core.semantic.delivery_gaps import failures
from core.semantic.page_classification import is_classification
from core.events.extraction.writers import EVENT_COLUMNS, PAGE_COLUMNS, write_rows_csv
from core.events.filtering.service import process_one_events_file
from core.tools.consegna.plan import discover, DeliveryGroup
from core.tools.consegna.coverage import inventory, lot_name
from core.tools.consegna.reports import finish_reports
from core.tools.recupero_lacune.counts import recount
from core.workspace.store import POLICY
from core.pipeline.fingerprints import fingerprint
from core.pipeline.task_store import run_lease
from core.tools.recupero_lacune.inventory import read_rows


def _write_tables(docs, path, *, projected=None):
    path.mkdir(parents=True)
    events=projected if projected is not None else [e['value'] for doc in docs for p in doc['pages'] for e in p['entities']
            if e['type']=='event' and event_pairing_status(e)=='READY']
    events.sort(key=lambda e:(e.get('_semantic_order',10**30),e['event_id']))
    pages=[p['page_record'] for doc in docs for p in doc['pages']]
    pages.sort(key=lambda p:p.get('_semantic_order',0))
    write_rows_csv(rows=events,columns=EVENT_COLUMNS,out_csv=path/'events.csv')
    write_rows_csv(rows=pages,columns=PAGE_COLUMNS,out_csv=path/'pages.csv')


def build_lot(workspace, lot, runs, *, expected=None, publish=True):
    """Pin one database revision, then use the existing counting and report services.

    No legacy Effective/Filtered manifests are written. Intermediate CSVs are
    scratch inputs, not authoritative artifacts.
    """
    runs=Path(runs).resolve()
    root=(runs/lot).resolve()
    if not root.is_relative_to(runs) or root==runs:
        raise ValueError('Invalid lot')
    block=runs/lot.split('/')[0]
    matches=[g for g in discover(block) if root in g.roots]
    if len(matches)!=1:
        raise ValueError('Lot not in delivery inventory')
    group=matches[0]
    # Preserve the configured counting question. A selected lot is explicitly
    # a partial delivery when a group spans several lots.
    scope=DeliveryGroup(group.name,group.rule,group.question,[root])
    if not publish and scope.rule=='in_attesa':
        raise ValueError('Counting rule not confirmed')
    # Reuse the existing employee-level pairing/enrichment cache; isolate
    # lots and counting criteria, serialize cache writers.
    cache=workspace.path.parent/'.workspace-counts'/fingerprint([lot,scope.rule,scope.columns])
    with run_lease(cache/'.writer.lock'):
        return _build(workspace,lot,runs,root,block,group,scope,cache,expected,publish)


def _build(workspace,lot,runs,root,block,group,scope,cache,expected,publish):
    with workspace.transaction() as db:
        workspace._check(db,expected)
        workspace._require_projection(db,lot)
        baseline,parsed=workspace._baseline(db,lot)
        composed=workspace._compose(db,lot) if publish else None
        projected=None if publish else [json.loads(r[0]) for r in db.execute(
            'SELECT payload FROM ready_projection WHERE lot=?',(lot,))]
        reviewed={s['ref'] for s in workspace._sources(db,lot) if s['kind']=='review' and s['active'] and not is_classification(s['payload'])}
        revision=workspace._revision(db)
    selected=summarize(composed['documents'],failures(root),reviewed=reviewed) if publish else None
    with TemporaryDirectory(prefix='.workspace-delivery-',dir=block) as tmp:
        scratch=Path(tmp)
        paths={k:scratch/k for k in ('parsed','effective','filtered')}
        _write_tables(baseline,paths['parsed'])
        _write_tables(composed['documents'] if publish else baseline,paths['effective'],projected=projected)
        filtered=process_one_events_file(paths['effective']/'events.csv',output_dir=str(paths['filtered']))
        if filtered['status']!='ok':
            raise RuntimeError('Filter Midnights failed')
        staging=scratch/'consegna'
        folder=staging/scope.name
        folder.mkdir(parents=True)
        sources={root:paths}
        files,links=inventory(scope.name,[root],folder,semantic_sources=sources,allow_revisions=True)
        write_rows_csv(rows=[],columns=scope.columns,out_csv=folder/'conteggi.csv')
        recalculated=recount(block/scope.name,folder,[root],cache,None,1,from_sources=True,
                event_paths=[paths['filtered']/'events.cleaned.csv'])
        if not publish:
            rows=list(read_rows(cache/'conteggi.csv'))
            return dict(lot=lot,revision=revision,parsed_generation=parsed['generation'],policy=POLICY,
                        partial_group=len(group.roots)>1,ready_events=len(projected),rule=scope.rule,
                        total_shifts=sum(int(row['totale']) for row in rows),employees_recomputed=recalculated)
        if scope.rule=='in_attesa':
            (folder/'conteggi.csv').unlink()
        else:
            for ext in ('csv','xlsx'):
                copyfile(cache/f'conteggi.{ext}',folder/f'conteggi.{ext}')
        critical={(lot_name(scope.name,root),fid):item for fid,item in selected['delivery_files'].items()}
        total=finish_reports(scope,folder,files,links,cache,critical=critical)
        receipt=dict(lot=lot,revision=revision,parsed_generation=parsed['generation'],policy=POLICY,
                     profile=composed['profile'],partial_group=len(group.roots)>1,ready_events=composed['report']['ready_events'],
                     total_shifts=total,rule=scope.rule)
        (folder/'workspace_snapshot.json').write_text(json.dumps(receipt,ensure_ascii=False,indent=2),encoding='utf-8')
        (folder/'integrazioni.json').write_text(json.dumps([{'lot':lot,**composed['report']}],ensure_ascii=False),encoding='utf-8')
        if publish:
            target=block/('consegna_workspace_'+datetime.now().strftime('%Y%m%d_%H%M%S')+'_'+uuid4().hex[:8])
            staging.rename(target)
            receipt['output']=str(target.relative_to(runs))
        return receipt
