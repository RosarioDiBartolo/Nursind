"""Generate complete delivery groups from a single production Workspace snapshot."""
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory
from datetime import datetime, timezone
from shutil import copyfile
from uuid import uuid4
import json
import logging

from core.semantic.models import event_pairing_status
from core.semantic.gap_summary import summarize
from core.semantic.delivery_gaps import failures, DeliveryGaps
from core.semantic.page_classification import is_classification
from core.semantic.source import pending_path
from core.semantic.publication import manifest
from core.events.extraction.writers import EVENT_COLUMNS, PAGE_COLUMNS, write_rows_csv
from core.events.filtering.service import process_one_events_file
from core.tools.consegna.plan import discover
from core.tools.consegna.coverage import inventory, lot_name
from core.tools.consegna.reports import finish_reports
from core.tools.recupero_lacune.counts import recount
from core.tools.recupero_lacune.inventory import read_rows
from core.workspace.store import POLICY
from core.pipeline.fingerprints import fingerprint, file_digest, code_digest
from core.pipeline.task_store import run_lease
from core.pipeline.checkpoint_store import require_complete
from core.drive.scan.inventory import read_inventory, identity as scan_identity
from core.drive.io_json import write_json

logger=logging.getLogger(__name__)
CORE=Path(__file__).parent.parent
DELIVERY_VERSION=code_digest([__file__, CORE/'semantic/gap_summary.py',CORE/'shift_logic.py',
    CORE/'tools/recupero_lacune/counts.py',*sorted((CORE/'tools/consegna').glob('*.py')),
    *sorted((CORE/'events/filtering').rglob('*.py')),
    *sorted((CORE/'shifts').rglob('*.py')),
    *sorted((CORE/'tools/turni_custom_counts').glob('*.py'))])
INVENTORY=('scan/included.index.json','documents/included_documents.index.json',
           'documents/excluded_documents.index.json','scan/scan_directory.report.json',
           'documents/extract_documents_from_index.report.json')
MANIFEST='delivery_manifest.json'
OUTPUTS=frozenset(('conteggi.csv','conteggi.xlsx','conteggi.pdf','lacune_file.csv','lacune_file.pdf',
    'copertura_file.csv','copertura_cartelle.csv','verifica_copertura.md','QUESITO.md',
    'integrazioni.json','workspace_snapshot.json',MANIFEST))


def _write_tables(docs,path,*,projected=None):
    path.mkdir(parents=True)
    events=projected if projected is not None else [e['value'] for doc in docs for p in doc['pages']
                for e in p['entities'] if e['type']=='event' and event_pairing_status(e)=='READY']
    events.sort(key=lambda e:(e.get('_semantic_order',10**30),e['event_id']))
    pages=[p['page_record'] for doc in docs for p in doc['pages']]
    pages.sort(key=lambda p:p.get('_semantic_order',0))
    write_rows_csv(rows=events,columns=EVENT_COLUMNS,out_csv=path/'events.csv')
    write_rows_csv(rows=pages,columns=PAGE_COLUMNS,out_csv=path/'pages.csv')


def _lot(runs,root):
    return root.resolve().relative_to(runs).as_posix()


def inventory_identity(root, *, db=None, lot=None):
    data=read_inventory(root, db=db, lot=lot)
    values={INVENTORY[0]:scan_identity(data)}
    for i,name in enumerate(INVENTORY):
        if i==0:
            continue
        path=root/name
        if not path.is_file() and i<3:
            raise ValueError(f'Inventario mancante: {root}/{name}')
        values[name]=file_digest(path) if path.is_file() else None
    return values


def group_identity(workspace,db,runs,group):
    """Fingerprint only this group, not unrelated Workspace revisions."""
    lots=[]
    for root in group.roots:
        lot=_lot(runs,root)
        row=db.execute('SELECT manifest,artifacts FROM lots WHERE id=?',(lot,)).fetchone()
        if row is None:
            raise ValueError(f'Lotto non importato: {lot}')
        if Path(row['artifacts']).resolve()!=root.resolve():
            raise ValueError(f'Percorso Workspace diverso dall’inventario: {lot}')
        checkpoint_revision=require_complete(db,lot)
        workspace._require_projection(db,lot)
        parsed=json.loads(row['manifest'])
        if pending_path(root).exists():
            raise ValueError(f'Pubblicazione Parsed in corso: {lot}')
        if (root/'parsed/run_manifest.json').is_file() and manifest(root,'parsed')['generation']!=parsed['generation']:
            raise ValueError(f'Nuovo Parsed da sincronizzare: {lot}')
        if parsed.get('storage') == 'sqlite':
            from core.workspace.parsed import checked_manifest
            checked_manifest(root, db, lot, parsed)
        elif checkpoint_revision is not None and db.execute("SELECT 1 FROM checkpoint_units WHERE lot=? AND step='extract_documents' LIMIT 1",(lot,)).fetchone():
            # For legacy imports compare the sealed parser input
            # fingerprint with the active Extract artifacts to reject mixed revisions.
            from core.semantic.source import parser_manifest
            from core.events.extraction.selective_pages import input_identities
            from core.drive.text_extraction_csv import find_text_extraction_csvs, read_text_extraction_rows
            provenance=parser_manifest(root,parsed) or {}
            docs=root/'documents'
            digest,_=input_identities(read_text_extraction_rows(find_text_extraction_csvs(docs),hydrate_text=False),str(docs))
            if provenance.get('input_fingerprint')!=digest:
                raise ValueError(f'Parsed non aggiornato rispetto a Extract: {lot}')
        status=workspace.projection_status(db,lot,parsed['document_hashes'])
        if status['composition_pending'] or status['projection_pending']:
            raise ValueError(f'Proiezioni da aggiornare: {lot}')
        sources=[r[0] for r in db.execute('SELECT id FROM sources WHERE lot=? AND active=1 ORDER BY rowid',(lot,))]
        lots.append(dict(lot=lot,parsed_generation=parsed['generation'],active_sources=fingerprint(sources),
                         inventory=inventory_identity(root, db=db, lot=lot)))
        if checkpoint_revision is not None:
            lots[-1]['checkpoint_revision']=checkpoint_revision
    identity=dict(group=group.name,rule=group.rule,question=group.question,columns=group.columns,
                  lots=lots,policy=POLICY,delivery_version=DELIVERY_VERSION)
    return dict(identity=identity,fingerprint=fingerprint(identity),revision=workspace._revision(db))


def _projected_selection(db,lot,failed):
    selected=DeliveryGaps(failed)
    for record in db.execute("SELECT payload FROM explorer_projection WHERE lot=? AND stage='effective'",(lot,)):
        row=json.loads(record[0])
        # Reasons are the ordered suffix after delivery-count entries.
        prefix=sum(k!='ai_not_recovered' for k in row['delivery_counts'])
        reasons=Counter()
        for issue in row['operational_issues'][prefix:]:
            reasons[issue['kind']]+=issue['count']
        selected.add_selection(dict(source_file_id=row['source_file_id'],page_no=row['page'],
                                    source_employee=row['employee']),row['key'],row['page'],
                               dict(counts=row['delivery_counts'],reasons=dict(reasons)))
    return selected.finish()


def _verify_projection(db,lot,composed,selected,projected,failed):
    events=[e['value'] for d in composed['documents'] for p in d['pages'] for e in p['entities']
            if e['type']=='event' and event_pairing_status(e)=='READY']
    if Counter(map(fingerprint,events))!=Counter(map(fingerprint,projected)):
        raise ValueError(f'Timbrature diverse dalle proiezioni Explorer: {lot}; eseguire workspace refresh --force')
    counts,files=_projected_selection(db,lot,failed)
    if selected['delivery']!=counts or selected['delivery_files']!=files:
        raise ValueError(f'Lacune diverse dalle proiezioni Explorer: {lot}; eseguire workspace refresh --force')


def _snapshot(workspace,runs,scope,scratch,*,expected=None,publish=True):
    paths,critical,reports={}, {}, []
    ready=0
    scan_ids=set()
    with workspace.transaction() as db:
        workspace._check(db,expected)
        identity=group_identity(workspace,db,runs,scope)
        for index,root in enumerate(scope.roots,1):
            lot=_lot(runs,root)
            logger.info('%s | snapshot %d/%d | %s',scope.name,index,len(scope.roots),lot)
            ids=set(read_inventory(root, db=db, lot=lot)['included'])
            if scan_ids & ids:
                raise ValueError(f'ID file duplicati tra lotti del gruppo {scope.name}; risolvere la sovrapposizione prima del conteggio')
            scan_ids.update(ids)
            baseline,_=workspace._baseline(db,lot)
            composed=workspace._compose(db,lot) if publish else None
            projected=[json.loads(r[0]) for r in db.execute(
                'SELECT payload FROM ready_projection WHERE lot=?',(lot,))]
            ready+=len(projected)
            dirs={k:scratch/str(index)/k for k in ('parsed','effective','filtered')}
            paths[root]=dirs
            _write_tables(baseline,dirs['parsed'])
            if publish:
                reviewed={s['ref'] for s in workspace._sources(db,lot) if s['kind']=='review'
                          and s['active'] and not is_classification(s['payload'])}
                failed=failures(root)
                selected=summarize(composed['documents'],failed,reviewed=reviewed,decisions=composed['decisions'])
                _verify_projection(db,lot,composed,selected,projected,failed)
                _write_tables(composed['documents'],dirs['effective'],projected=projected)
                for fid,item in selected['delivery_files'].items():
                    key=(lot_name(scope.name,root),fid)
                    if key in critical:
                        raise ValueError(f'Identità file duplicata nella consegna: {scope.name}')
                    critical[key]=item
                reports.append({'lot':lot,**composed['report']})
            else:
                _write_tables(baseline,dirs['effective'],projected=projected)
    return identity,paths,critical,reports,ready


def build_group(workspace,runs,block,scope,*,expected=None,publish=True,workers=1,target=None,force=False):
    """All lots in a group share one employee history, one SQLite read snapshot."""
    runs=Path(runs).resolve()
    if not 1<=workers<=32:
        raise ValueError('Workers: scegliere un valore tra 1 e 32')
    if not publish and scope.rule=='in_attesa':
        raise ValueError('Counting rule not confirmed')
    lot_ids=[_lot(runs,r) for r in scope.roots]
    cache=workspace.path.parent/'.workspace-counts'/fingerprint([lot_ids,scope.rule,scope.columns])
    with run_lease(cache/'.writer.lock'):
        if target is not None:
            target=Path(target)
            if target.is_symlink() or target.resolve()!=block/'Consegna-v2'/scope.name:
                raise ValueError('Destinazione locale non valida')
            with workspace.transaction() as db:
                workspace._check(db,expected)
                current=group_identity(workspace,db,runs,scope)
            previous=read_receipt(target)
            if not force and receipt_current(target,previous,current):
                return dict(previous,status='unchanged',output=str(target.relative_to(runs)),employees_recomputed=0)
        with TemporaryDirectory(prefix='.workspace-delivery-',dir=block) as tmp:
            scratch=Path(tmp)
            identity,paths,critical,reports,ready=_snapshot(workspace,runs,scope,scratch,expected=expected,publish=publish)
            for dirs in paths.values():
                filtered=process_one_events_file(dirs['effective']/'events.csv',output_dir=str(dirs['filtered']))
                if filtered['status']!='ok':
                    raise RuntimeError('Filter Midnights failed')
            staging=scratch/'consegna'
            folder=staging/scope.name
            folder.mkdir(parents=True)
            files,links=inventory(scope.name,scope.roots,folder,semantic_sources=paths,allow_revisions=True)
            write_rows_csv(rows=[],columns=scope.columns,out_csv=folder/'conteggi.csv')
            recalculated=recount(block/scope.name,folder,scope.roots,cache,None,workers,from_sources=True,
                 event_paths=[p['filtered']/'events.cleaned.csv' for p in paths.values()],workspace_sources=True)
            receipt=dict(**identity,group=scope.name,lots=lot_ids,lot=lot_ids[0] if len(lot_ids)==1 else None,
                         parsed_generation=identity['identity']['lots'][0]['parsed_generation'] if len(lot_ids)==1 else None,
                         policy=POLICY,partial_group=False,ready_events=ready,rule=scope.rule,
                         employees_recomputed=recalculated)
            if not publish:
                return dict(receipt,total_shifts=sum(int(row['totale']) for row in read_rows(cache/'conteggi.csv')))
            if scope.rule=='in_attesa':
                (folder/'conteggi.csv').unlink()
            else:
                for ext in ('csv','xlsx'):
                    copyfile(cache/f'conteggi.{ext}',folder/f'conteggi.{ext}')
            total=finish_reports(scope,folder,files,links,cache,critical=critical)
            # External extraction/scan inputs are not covered by SQLite's snapshot.
            for root,entry in zip(scope.roots,identity['identity']['lots']):
                if inventory_identity(root)!=entry['inventory']:
                    raise ValueError(f'Inventario modificato durante la generazione: {root}')
            receipt.update(total_shifts=total,recovery_pages=sum(len(i['pages']) for i in critical.values()),
                           generated_at=datetime.now(timezone.utc).isoformat(),
                           profile=dict(ai=True,manual=True,historical_ai=True,adjacent_recovery=True,period_recovery=True,disabled_sources=[]))
            write_json(str(folder/'workspace_snapshot.json'),receipt)
            write_json(str(folder/'integrazioni.json'),reports)
            if target is not None:
                reuse_unchanged_reports(folder,target,receipt)
            receipt['files']={p.name:file_digest(p) for p in sorted(folder.iterdir()) if p.is_file()}
            write_json(str(folder/MANIFEST),receipt)
            if target is None:
                destination=block/('consegna_workspace_'+datetime.now().strftime('%Y%m%d_%H%M%S')+'_'+uuid4().hex[:8])
                staging.rename(destination)
                return dict(receipt,status='generated',output=str(destination.relative_to(runs)))
            from core.workspace.delivery_local import replace_group
            replace_group(folder,target)
            return dict(receipt,status='generated',output=str(target.relative_to(runs)))


def reuse_unchanged_reports(folder,target,receipt):
    """Preserve binary report bytes when their visible inputs are unchanged."""
    previous=read_receipt(target)
    if not previous or previous.get('identity',{}).get('delivery_version')!=DELIVERY_VERSION:
        return
    def unchanged(name):
        return ((folder/name).is_file() and (target/name).is_file() and
                file_digest(folder/name)==file_digest(target/name)==previous['files'].get(name))
    candidates=[]
    if unchanged('conteggi.csv') and unchanged('QUESITO.md'):
        candidates.extend(('conteggi.xlsx','conteggi.pdf'))
    if unchanged('lacune_file.csv'):
        candidates.append('lacune_file.pdf')
    for name in candidates:
        if (target/name).is_file() and (folder/name).is_file() and file_digest(target/name)==previous['files'].get(name):
            copyfile(target/name,folder/name)


def read_receipt(folder):
    try:
        receipt=json.loads((folder/MANIFEST).read_text(encoding='utf-8-sig'))
        return receipt if isinstance(receipt.get('files'),dict) else None
    except (OSError,ValueError,TypeError,AttributeError):
        return None


def receipt_current(folder,receipt,current):
    if not receipt or receipt.get('fingerprint')!=current['fingerprint'] or receipt.get('identity')!=current['identity']:
        return False
    expected=set(receipt['files'])
    required=OUTPUTS-{MANIFEST,'conteggi.csv','conteggi.xlsx','conteggi.pdf'}
    if current['identity']['rule']!='in_attesa':
        required=OUTPUTS-{MANIFEST}
    if expected!=required:
        return False
    if any((folder/name).exists() for name in OUTPUTS-expected-{MANIFEST}):
        return False
    return all((folder/name).is_file() and file_digest(folder/name)==digest
               for name,digest in receipt['files'].items())


def build_lot(workspace,lot,runs,*,expected=None,publish=True):
    runs=Path(runs).resolve()
    root=(runs/lot).resolve()
    if not root.is_relative_to(runs) or root==runs:
        raise ValueError('Invalid lot')
    block=runs/lot.split('/')[0]
    matches=[g for g in discover(block) if root in g.roots]
    if len(matches)!=1:
        raise ValueError('Lot not in delivery inventory')
    # Never publish partial multi-lot counts as the official delivery.
    return build_group(workspace,runs,block,matches[0],expected=expected,publish=publish)
