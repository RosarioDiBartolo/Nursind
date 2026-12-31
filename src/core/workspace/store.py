"""Transactional Workspace source store. Existing runs are imported once, never edited."""
from contextlib import contextmanager, closing, nullcontext
from concurrent.futures import ProcessPoolExecutor, wait, FIRST_COMPLETED
from time import perf_counter
from multiprocessing import get_context
from collections import defaultdict
from collections import Counter
from dataclasses import asdict
import json
import logging
from pathlib import Path
import sqlite3
import zlib

from core.pipeline.fingerprints import fingerprint
from core.pipeline.task_store import run_lease
from core.integration.ai_review_state import INPUT, review_lock
from core.integration.manual_period import prepare_period, history_entries
from core.integration.ai_review_materialization import validate_review
from core.integration.calendar_source_lineage import predecessor
from core.integration.service import canonical_views
from core.integration.revision_values import event_attributes
from core.semantic.manual_gap_review import load_reviews
from core.semantic.models import validate_document
from core.semantic.publication import read_documents
from core.semantic.source import current_parsed, parser_lock
from core.workspace.composition import Profile, compose, describe_profile, enabled_sources
from core.workspace.profile_settings import SETTINGS, public_settings
from core.semantic.page_classification import prepare_classification
from core.semantic.manual_gap_review import reviewed_gaps
from core.workspace.projection import POLICY, identities, projection_identity, build_document, project_document, page_detail, compatible_projection_policy, proof_document
from core.workspace.projection_schema import upgrade_page_projection
from core.workspace.canonical_projection_materializer import document_state_rows
from core.workspace.documentary_page_coverage import document_receipts
from core.workspace.page_state_storage import (
    approved_review_scope, archive_history, bind_review_scope, enabled as canonical_state_enabled, source_history,
)
from core.workspace.saved_reading_state import apply_recorded_decisions
from core.workspace import saved_coverage_intake
from core.pipeline.progress import progress_operation
from core.pipeline.checkpoint_plan import initialize_checkpoints


def dump(value):
    return json.dumps(value, ensure_ascii=False, separators=(',', ':'))


class ManualDependencyError(ValueError):
    def __init__(self, identities):
        self.identities=sorted(set(identities))
        super().__init__('Manual integration has dependent revisions or proposals')


class Workspace:
    def __init__(self, path):
        self.path = Path(path).resolve()

    def initialize(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(self.path, timeout=30)) as db:
            db.execute('PRAGMA journal_mode=WAL')
            db.execute('PRAGMA foreign_keys=ON')
            with progress_operation('Workspace | schema SQLite', quiet=True) as progress:
                try:
                    db.executescript('BEGIN IMMEDIATE;\n' + Path(__file__).with_name('schema.sql').read_text(encoding='utf-8'))
                    progress.set_activity('verifica e aggiornamento indice pagine')
                    migrated = upgrade_page_projection(db)
                    initialize_checkpoints(db)
                    self._revision(db)
                    db.commit()
                    if migrated:
                        progress.finish(details=f'indice pagine consolidato | output={self.path}')
                except BaseException:
                    db.rollback()
                    raise

    @contextmanager
    def checkpoints(self, lot, *, recover_steps=()):
        """S2/S3 lot coordinator; confirm(..., db=db) joins transaction(write=True)."""
        from core.pipeline.checkpoint_store import checkpoint_coordinator
        with progress_operation(f'Workspace | checkpoint schema | {self.path}', quiet=True):
            self.initialize()
        with checkpoint_coordinator(self.path, lot, recover_steps=recover_steps) as store:
            yield store

    def checkpoint_status(self, lot):
        from core.pipeline.checkpoint_store import checkpoint_status
        return checkpoint_status(self.path, lot)

    @contextmanager
    def transaction(self, *, write=False, interactive=False):
        if not self.path.is_file():
            raise FileNotFoundError('Workspace not initialized')
        with closing(sqlite3.connect(self.path.as_uri()+'?mode=rw', uri=True, timeout=.25 if write else 30)) as db:
            db.row_factory = sqlite3.Row
            db.execute('PRAGMA foreign_keys=ON')
            if write:
                from core.pipeline.sqlite_lock import begin_immediate
                mode='interactive' if interactive else 'background'
                begin_immediate(db,max_wait=4 if interactive else 180,interval=.1,
                    on_wait=lambda elapsed:logging.getLogger(__name__).info(
                        'Workspace | attesa writer SQLite | mode=%s | elapsed=%.1fs',mode,elapsed))
            else:
                db.execute('BEGIN')
            try:
                self._revision(db)
                yield db
                db.commit()
            except BaseException:
                db.rollback()
                raise

    @staticmethod
    def _revision(db):
        schema = db.execute("SELECT value FROM metadata WHERE key='schema'").fetchone()
        if not schema or schema[0] != 1:
            raise ValueError('Unsupported Workspace schema')
        return db.execute("SELECT value FROM metadata WHERE key='revision'").fetchone()[0]

    def _record(self, db, action, lot, source_id=None, detail=None):
        revision = self._revision(db)+1
        db.execute("UPDATE metadata SET value=? WHERE key='revision'", (revision,))
        db.execute('INSERT INTO changes(revision,action,lot,source_id,detail) VALUES(?,?,?,?,?)',
                   (revision,action,lot,source_id,dump(detail or {})))
        return revision

    def _check(self, db, expected):
        if expected is not None and (type(expected) is not int or expected != self._revision(db)):
            raise ValueError('Workspace changed; reload before editing')

    def has_lot(self, lot):
        if not self.path.is_file():
            return False
        with self.transaction() as db:
            return db.execute('SELECT 1 FROM lots WHERE id=?',(lot,)).fetchone() is not None

    def status(self, lot):
        if not self.path.is_file():
            return dict(managed=False)
        with self.transaction() as db:
            row = db.execute('SELECT projection_policy FROM lots WHERE id=?',(lot,)).fetchone()
            return dict(managed=bool(row),revision=self._revision(db),projection_current=bool(row and compatible_projection_policy(row[0])))

    def _add_source(self, db, lot, ref, kind, origin, payload, *, active=True):
        ident = fingerprint([lot,ref,kind,payload])
        db.execute('INSERT OR IGNORE INTO sources(id,lot,ref,kind,origin,payload,active) VALUES(?,?,?,?,?,?,?)',
                   (ident,lot,ref,kind,origin,dump(payload),int(active)))
        return ident

    def _sources(self, db, lot, doc=None):
        if doc is None:
            sql = 'SELECT s.* FROM sources s JOIN pages p ON p.lot=s.lot AND p.ref=s.ref WHERE s.lot=?'
            args = [lot]
        else:
            # Start from the document's indexed pages, not every source in the lot.
            sql = ('SELECT s.* FROM pages p CROSS JOIN sources s ON p.lot=s.lot AND p.ref=s.ref '
                   'WHERE p.lot=? AND p.doc=?')
            args = [lot,doc]
        return [dict(row, payload=json.loads(row['payload']), active=bool(row['active']))
                for row in db.execute(sql+' ORDER BY s.rowid',args)]

    def _baseline(self, db, lot, doc=None, *, parsed=None):
        if parsed is None:
            row = db.execute('SELECT manifest FROM lots WHERE id=?',(lot,)).fetchone()
            if row is None:
                raise KeyError('Lot not imported')
            parsed = json.loads(row['manifest'])
        documents, pages = {}, {}
        args = (lot,) if doc is None else (lot,doc)
        condition = 'lot=?' if doc is None else 'lot=? AND id=?'
        for row2 in db.execute('SELECT * FROM documents WHERE '+condition+' ORDER BY id',args):
            documents[row2['id']] = dict(json.loads(row2['payload']), pages=[])
        if doc is not None and doc not in documents:
            raise KeyError('Unknown document')
        condition = 'lot=?' if doc is None else 'lot=? AND doc=?'
        for p in db.execute('SELECT * FROM pages WHERE '+condition+' ORDER BY doc,ordinal',args):
            page = dict(json.loads(p['payload']), entities=[], gaps=[])
            pages[p['ref']] = page
            documents[p['doc']]['pages'].append(page)
        for table, field in (('parsed_entities','entities'),('parsed_gaps','gaps')):
            if doc is None:
                sql = f'SELECT e.ref,e.payload FROM {table} e JOIN pages p ON p.lot=e.lot AND p.ref=e.ref WHERE e.lot=?'
            else:
                # SQLite otherwise may scan all lot entities for each document.
                # CROSS JOIN fixes the indexed pages -> page entities loop order.
                sql = (f'SELECT e.ref,e.payload FROM pages p CROSS JOIN {table} e '
                       'ON p.lot=e.lot AND p.ref=e.ref WHERE p.lot=? AND p.doc=?')
            for item in db.execute(sql+' ORDER BY e.ref,e.ordinal',args):
                pages[item['ref']][field].append(json.loads(item['payload']))
        if doc is not None:
            parsed = dict(parsed,document_hashes={doc:parsed['document_hashes'][doc]})
        return list(documents.values()), parsed

    def read_parsed(self, lot, document_id=None):
        """Read an immutable snapshot of the active original, including imported lots."""
        with self.transaction() as db:
            docs, info = self._baseline(db, lot, document_id)
            if {doc['document_id']:fingerprint(validate_document(doc)) for doc in docs} != info['document_hashes']:
                raise ValueError('Corrupt Parsed baseline')
            return docs, info

    def _doc(self, db, lot, ref):
        row = db.execute('SELECT doc FROM pages WHERE lot=? AND ref=?',(lot,ref)).fetchone()
        if not row:
            raise KeyError('Unknown page')
        return row[0]

    def _compose(self, db, lot, profile=Profile(), doc=None):
        docs, parsed = self._baseline(db,lot,doc)
        sources = self._sources(db,lot,doc)
        result = compose(docs,parsed,sources,profile,build_report=doc is None)
        result['revision'] = self._revision(db)
        result['profile'] = asdict(profile)
        definition = describe_profile(profile)
        result['composition'] = dict(definition, identity=fingerprint([
            parsed['document_hashes'], definition, [s['id'] for s in enabled_sources(sources, profile)]
        ]))
        return result

    def _edit_snapshot(self, lot, ref, expected):
        """Compose from a consistent read snapshot, not under the writer lock."""
        with self.transaction() as db:
            self._check(db,expected)
            self._require_projection(db,lot)
            doc=self._doc(db,lot,ref)
            return doc,self._compose(db,lot,doc=doc),self._revision(db)

    def _check_edit_snapshot(self, db, lot, ref, doc, revision):
        # Every canonical source/Parsed publication advances the global
        # revision. A stale snapshot must be rejected, never replayed silently.
        self._check(db,revision)
        self._require_projection(db,lot)
        if self._doc(db,lot,ref)!=doc:
            raise ValueError('Workspace changed; reload before editing')

    def compose(self, lot, profile=Profile()):
        with self.transaction() as db:
            return self._compose(db,lot,profile)

    def _write_projection(self, db, lot, result, keys):
        """Publish the exact document delta, preserving document-wide dependencies.

        The projector still sees every page. Compare serialized values, not just
        the edited ref or event count: neighbouring pages can change through
        calendar recovery, strategies or review. Unchanged rows never get a
        write lock operation, WAL record or trigger.
        """
        doc=result['document']
        def existing(table, fields, key_size):
            # Start from pages_document_number rather than scanning the lot.
            columns=','.join('r.'+field for field in fields)
            rows=db.execute(f'SELECT {columns} FROM pages p CROSS JOIN {table} r '
                            'ON r.lot=p.lot AND r.ref=p.ref WHERE p.lot=? AND p.doc=?',(lot,doc))
            return {tuple(row[:key_size]):tuple(row[key_size:]) for row in rows}

        def same_detail(old, new):
            if old == (new,):
                return True
            if old is None:
                return False
            try:
                # Imported/bulk and interactive compositions can serialize
                # object keys in different orders. Compare canonical JSON,
                # preserving arrays and scalar types; corrupt data is replaced.
                canonical=lambda value:json.dumps(json.loads(zlib.decompress(value)),
                    sort_keys=True,ensure_ascii=False,separators=(',',':'))
                return canonical(old[0])==canonical(new)
            except (TypeError,ValueError,zlib.error):
                return False

        previous_details=existing('detail_projection',('ref','payload'),1)
        details=[row for row in result['details'] if not same_detail(previous_details.get((row[1],)),row[2])]
        db.executemany('INSERT INTO detail_projection VALUES(?,?,?) ON CONFLICT(lot,ref) DO UPDATE SET payload=excluded.payload',details)

        current=existing('ready_projection',('ref','entity_id','payload'),2)
        ready={(row[1],row[2]):row for row in result['ready']}
        if len(ready)!=len(result['ready']):
            raise ValueError('Duplicate READY projection identity')
        db.executemany('DELETE FROM ready_projection WHERE lot=? AND ref=? AND entity_id=?',
                       ((lot,*key) for key in current.keys()-ready.keys()))
        db.executemany('INSERT INTO ready_projection VALUES(?,?,?,?) ON CONFLICT(lot,ref,entity_id) DO UPDATE SET payload=excluded.payload',
                       (row for key,row in ready.items() if current.get(key)!=(row[3],)))

        current=existing('explorer_projection',('ref','stage','payload','ready','open_gaps','ai_missing','period_eligible'),2)
        if canonical_state_enabled(db):
            previous_rows = {}
            for (ref, stage), (payload, *_) in current.items():
                if stage == 'effective':
                    previous_rows[ref] = json.loads(payload)
            result = document_state_rows(result, self._sources(db, lot, doc), keys, self._revision(db),
                                         documentary_receipts=document_receipts(db, lot, doc),
                                         review_scope=lambda ident: approved_review_scope(db, ident),
                                         history_records=source_history(db, lot, doc),
                                         archived_history=archive_history(db, lot, doc),
                                         previous_rows=previous_rows,
                                         changed_details={ref for _, ref, _ in details},
                                         previous_details={ref: payload for (ref,), (payload,) in previous_details.items()})
            result = apply_recorded_decisions(db, lot, result, keys)
        rows=[row for row in result['rows'] if current.get((row[1],row[2]))!=tuple(row[3:])]
        db.executemany("""INSERT INTO explorer_projection
            (lot,ref,stage,payload,ready,open_gaps,ai_missing,period_eligible) VALUES(?,?,?,?,?,?,?,?)
            ON CONFLICT(lot,ref,stage) DO UPDATE SET payload=excluded.payload,
            ready=excluded.ready,open_gaps=excluded.open_gaps,ai_missing=excluded.ai_missing,
            period_eligible=excluded.period_eligible""", rows)
        db.execute('INSERT INTO document_projection VALUES(?,?,?,?) ON CONFLICT(lot,doc) DO UPDATE SET '
                   'composition_key=excluded.composition_key,projection_key=excluded.projection_key '
                   'WHERE document_projection.composition_key IS NOT excluded.composition_key '
                   'OR document_projection.projection_key IS NOT excluded.projection_key',(lot,doc,*keys))

    def _project(self, db, lot, result):
        # Interactive edits use the same projector as the bulk worker path.
        parsed=json.loads(db.execute('SELECT manifest FROM lots WHERE id=?',(lot,)).fetchone()[0])
        decisions=defaultdict(list)
        for d in result['decisions']:
            decisions[d['page_ref']].append(d)
        for doc in result['documents']:
            key=doc['document_id']
            sources=self._sources(db,lot,key)
            local=[d for p in doc['pages'] for d in decisions[p['page_ref']]]
            old=db.execute('SELECT composition_key,projection_key FROM document_projection WHERE lot=? AND doc=?',(lot,key)).fetchone()
            proof_packets=proof_document(parsed,key)
            include_parsed=not old or old[1]!=projection_identity(old[0],proof_packets=proof_packets)
            # A current parsed list projection is immutable on manual edits;
            # don't decode the same original document again just to skip it.
            original=self._baseline(db,lot,key,parsed=parsed)[0][0] if include_parsed else None
            self._write_projection(db,lot,project_document(lot,original,doc,local,sources,include_parsed=include_parsed),
                                   identities(parsed['document_hashes'][key],sources,proof_packets=proof_packets))

    def _cached_document(self, db, lot, original):
        """Reuse only when the caller has verified the composition fingerprint."""
        pages,decisions=[],[]
        try:
            for p in original['pages']:
                row=db.execute('SELECT payload FROM detail_projection WHERE lot=? AND ref=?',(lot,p['page_ref'])).fetchone()
                if row is None:
                    return None
                detail=json.loads(zlib.decompress(row[0]))
                if detail['page']['page_ref']!=p['page_ref']:
                    return None
                pages.append(detail['page'])
                decisions.extend(detail['decisions'])
        except (ValueError,TypeError,KeyError,zlib.error):
            return None
        return dict(original,pages=pages),decisions

    def _document_plan(self, db, lot, hashes, *, force=False):
        checkpoint=db.execute("SELECT 1 FROM sqlite_master WHERE name='document_projection'").fetchone()
        old={r['doc']:(r['composition_key'],r['projection_key']) for r in db.execute(
            'SELECT * FROM document_projection WHERE lot=?',(lot,))} if checkpoint else {}
        active=defaultdict(list)
        # The source generation selects the key even when payloads are not loaded.
        for r in db.execute('''SELECT p.doc,s.id,CASE WHEN s.origin='documentary_verified'
                                THEN json_extract(s.payload,'$.schema') END AS schema
                                FROM sources s JOIN pages p ON p.lot=s.lot AND p.ref=s.ref
                                WHERE s.lot=? AND s.active=1 ORDER BY s.rowid''', (lot,)):
            active[r['doc']].append(dict(id=r['id'], active=True, payload={'schema': r['schema']}))
        parsed=json.loads(db.execute('SELECT manifest FROM lots WHERE id=?',(lot,)).fetchone()[0])
        plan=[]
        stats=Counter(documents=len(hashes),recomposed=0,reprojected=0,reused=0)
        for key,digest in sorted(hashes.items()):
            keys=identities(digest,active[key],proof_packets=proof_document(parsed,key))
            if not force and old.get(key)==keys:
                stats['reused']+=1
                continue
            plan.append((key,keys))
        return old,plan,stats

    def projection_status(self, db, lot, hashes):
        old,plan,stats=self._document_plan(db,lot,hashes)
        compose=sum(key not in old or old[key][0]!=keys[0] for key,keys in plan)
        return dict(composition_pending=compose,projection_pending=len(plan)-compose,
                    reusable_documents=stats['reused'])

    def _rebuild(self, db, lot, *, workers=1, force=False, originals=None, executor=None):
        """One atomic publication per lot, bounded in-flight pure document jobs."""
        if type(workers) is not int or not 1<=workers<=32:
            raise ValueError('Workers must be between 1 and 32')
        started=perf_counter()
        parsed=json.loads(db.execute('SELECT manifest FROM lots WHERE id=?',(lot,)).fetchone()[0])
        hashes=parsed['document_hashes']
        from core.workspace.projection_compatibility import advance_compatible_documents
        with progress_operation('Workspace | verifica compatibilita proiezioni') as compatibility:
            compatible=0 if force else advance_compatible_documents(db,lot,hashes)
            compatibility.finish(details=f'documenti compatibili={compatible}')
        old,plan,stats=self._document_plan(db,lot,hashes,force=force)
        stats['reused_compatible']=compatible
        timings=Counter(read=0.0,composition=0.0,projection=0.0,sqlite=0.0)
        gaps=Counter()
        original_map={d['document_id']:d for d in originals or []}
        def task(key,keys):
            t=perf_counter()
            original=original_map.get(key)
            if original is None:
                original,=self._baseline(db,lot,key,parsed=parsed)[0]
            sources=self._sources(db,lot,key)
            cached=(self._cached_document(db,lot,original) if not force and key in old and old[key][0]==keys[0] else None)
            timings['read']+=perf_counter()-t
            stats['reprojected' if cached is not None else 'recomposed']+=1
            include_parsed=force or key not in old or old[key][1]!=projection_identity(old[key][0],proof_packets=proof_document(parsed,key))
            return lot,original,dict(parsed,document_hashes={key:hashes[key]}),sources,cached,include_parsed
        def publish(result,keys,progress):
            for name,value in result['timings'].items():
                timings[name]+=value
            t=perf_counter()
            self._write_projection(db,lot,result,keys)
            timings['sqlite']+=perf_counter()-t
            gaps.update(result['gap_states'])
            progress.advance()
        with progress_operation('Workspace | documenti da aggiornare',total=len(plan)) as progress:
            progress.set_activity(f'{lot} | riusati={stats["reused"]} | workers={workers}')
            if workers==1 or len(plan)<2:
                for key,keys in plan:
                    publish(build_document(*task(key,keys)),keys,progress)
            else:
                context=(nullcontext(executor) if executor is not None else
                         ProcessPoolExecutor(max_workers=workers,mp_context=get_context('spawn')))
                with context as pool:
                    pending={}
                    remaining=iter(plan)
                    def submit_next():
                        item=next(remaining,None)
                        if item:
                            key,keys=item
                            pending[pool.submit(build_document,*task(key,keys))]=keys
                    try:
                        for _ in range(min(len(plan),2*workers)):
                            submit_next()
                        while pending:
                            done,_=wait(pending,timeout=5,return_when=FIRST_COMPLETED)
                            for future in done:
                                keys=pending.pop(future)
                                publish(future.result(),keys,progress)
                                submit_next()
                    except BaseException:
                        for future in pending:
                            future.cancel()
                        raise
            progress.finish(details=f'ricomposti={stats["recomposed"]} | riproiettati={stats["reprojected"]} | riusati={stats["reused"]}')
        totals=db.execute("SELECT count(*),coalesce(sum(ready),0) FROM explorer_projection "
                          "WHERE lot=? AND stage='effective'",(lot,)).fetchone()
        # Use the same identity and extraction-error inventory as Explorer.
        root=Path(db.execute('SELECT artifacts FROM lots WHERE id=?',(lot,)).fetchone()[0])
        # A stale lot policy is published only after this transaction succeeds;
        # aggregate directly without asking overview to validate the old policy.
        from core.semantic.delivery_gaps import failures
        recovery=set(tuple(row) for row in db.execute("SELECT json_extract(payload,'$.source_file_id'),json_extract(payload,'$.page') "
                            "FROM explorer_projection WHERE lot=? AND stage='effective' "
                            "AND json_array_length(payload,'$.operational_issues')>0",(lot,)))
        technical=failures(root)
        for fid,entry in technical.items():
            recovery.update((fid,number) for number in entry['pages'])
        if stats['reused']:
            # Full gap-state report is unnecessary for refreshes. Do not report a
            # partial counter as the total of the lot.
            gaps=None
        return dict(**stats,pages=totals[0],ready_events=totals[1],recovery_pages=len(recovery),
                    documents_without_page=sum(not item['pages'] for item in technical.values()),
                    gap_states=dict(gaps) if gaps is not None else None,
                    timings={**{k:round(v,3) for k,v in timings.items()},
                             'wall':round(perf_counter()-started,3)})

    def _require_projection(self, db, lot):
        row = db.execute('SELECT projection_policy FROM lots WHERE id=?',(lot,)).fetchone()
        if not row:
            raise KeyError('Lot not imported')
        if not compatible_projection_policy(row[0]):
            raise ValueError('Composition policy changed; run workspace refresh')

    def refresh(self, lot, *, workers=1, force=False, executor=None):
        self.initialize()
        with self.transaction(write=True) as db:
            row=db.execute('SELECT projection_policy FROM lots WHERE id=?',(lot,)).fetchone()
            if row is None:
                raise KeyError('Lot not imported')
            result=self._rebuild(db,lot,workers=workers,force=force,executor=executor)
            db.execute('UPDATE lots SET projection_policy=? WHERE id=?',(POLICY,lot))
            changed=row[0]!=POLICY or result['recomposed'] or result['reprojected']
            revision=self._record(db,'refresh',lot) if changed else self._revision(db)
            return dict(revision=revision,**result)

    def pages(self, lot, *, employee='', name='', missing_period=False, open_only=False, offset=0, limit=50,
              group_by='none', expected=None, filters=None, stage='effective', focus=None, sort='employee',
              profile=Profile()):
        """Preview a read-only selection and its pre-pagination counts."""
        return self._query_pages(lot, employee=employee, name=name, missing_period=missing_period,
                                 open_only=open_only, offset=offset, limit=limit, group_by=group_by,
                                 expected=expected, filters=filters, stage=stage, focus=focus, sort=sort,
                                 profile=profile)

    def prepare_page_selection(self, lot, *, expected, group_by='none', group=None, filters=None,
                               employee='', name='', missing_period=False, open_only=False, stage='effective',
                               sort='employee', profile=Profile()):
        """Expand the filtered selection at the preview revision, including all pages of a group."""
        if type(expected) is not int:
            raise ValueError('Selection requires a Workspace revision')
        return self._query_pages(lot, employee=employee, name=name, missing_period=missing_period,
                                 open_only=open_only, group_by=group_by, group=group, expected=expected,
                                 filters=filters, stage=stage, sort=sort, prepare=True, profile=profile)

    def _query_pages(self, lot, *, expected, offset=0, limit=50, profile, **selection):
        from core.workspace.page_query import query_pages
        from core.workspace.profile_projection import projection_for

        lots = (lot,) if isinstance(lot, str) else tuple(dict.fromkeys(lot))
        if not lots:
            raise ValueError('Select at least one lot')
        with self.transaction() as db:
            revision = self._revision(db)
            self._check(db, expected)
            for name_in_scope in lots:
                self._require_projection(db, name_in_scope)
            table = projection_for(self, db, lots, selection['stage'], profile)
            result = query_pages(db, lots, limit=min(100, max(1, int(limit))),
                                 offset=max(0, int(offset)), preview=table=='preview_projection', **selection)
            return dict(revision=revision, **result)

    def _insert_baseline(self, db, lot, docs):
        from core.pipeline.completion import track_progress
        for doc in track_progress(docs,total=len(docs),stage='Workspace | registrazione Parsed in SQLite'):
            validate_document(doc)
            key = doc['document_id']
            db.execute('INSERT INTO documents VALUES(?,?,?)',
                       (lot,key,dump({k:v for k,v in doc.items() if k!='pages'})))
            pages,entities,gaps=[],[],[]
            for ordinal,page in enumerate(doc['pages']):
                ref=page['page_ref']
                pages.append((lot,ref,key,ordinal,int(page['page_record'].get('page_no') or ordinal+1),
                              page['page_record'].get('source_employee'),page['page_record'].get('source_file_name'),
                              dump({k:v for k,v in page.items() if k not in ('entities','gaps')})))
                for i,e in enumerate(page['entities']):
                    attrs=event_attributes(e) if e['type']=='event' else {}
                    entities.append((lot,ref,i,e['id'],e['type'],attrs.get('date'),attrs.get('time'),attrs.get('direction'),dump(e)))
                gaps.extend((lot,ref,i,g['gap_id'],g['type'],g['status'],dump(g)) for i,g in enumerate(page['gaps']))
            db.executemany('INSERT INTO pages VALUES(?,?,?,?,?,?,?,?)',pages)
            db.executemany('INSERT INTO parsed_entities VALUES(?,?,?,?,?,?,?,?,?)',entities)
            db.executemany('INSERT INTO parsed_gaps VALUES(?,?,?,?,?,?,?)',gaps)

    def import_lot(self, lot, artifacts, *, workers=1, executor=None):
        started=perf_counter()
        self.initialize()
        root = Path(artifacts).resolve()
        if not lot or not isinstance(lot,str):
            raise ValueError('Lot ID required')
        with run_lease(review_lock(root)), run_lease(parser_lock(root)):
            parsed = current_parsed(root)
            if parsed.get('storage') != 'sqlite':
                from core.semantic.source import verify_parsed
                verify_parsed(root, parsed)
            with self.transaction() as db:
                prior = db.execute('SELECT manifest,artifacts FROM lots WHERE id=?', (lot,)).fetchone()
                if prior and prior['artifacts'] == str(root) and json.loads(prior['manifest']) == parsed:
                    return dict(revision=self._revision(db), changed=False, detached=0)
            with progress_operation('Workspace | lettura Parsed',total=len(parsed['document_hashes'])) as progress:
                docs=[]
                for doc in read_documents(root,'parsed',parsed):
                    docs.append(doc)
                    progress.advance()
            history = history_entries(root)
            ai = json.loads((root/INPUT).read_text(encoding='utf-8-sig')) if (root/INPUT).is_file() else None
            reviews = load_reviews(root)
        read_seconds=perf_counter()-started
        with self.transaction(write=True) as db:
            inserted=perf_counter()
            if db.execute('SELECT 1 FROM lots WHERE id=?',(lot,)).fetchone():
                raise ValueError('Lot already imported; baseline replacement requires an explicit migration')
            db.execute('INSERT INTO lots VALUES(?,?,?,?)',(lot,dump(parsed),str(root),POLICY))
            incoming = saved_coverage_intake.incoming(self.path.parent, db, docs)
            self._insert_baseline(db,lot,docs)
            refs={p['page_ref'] for d in docs for p in d['pages']}
            for item in history:
                if item['page_ref'] not in refs:
                    self._detach(db,lot,parsed['generation'],item['page_ref'],'history',
                        'manual' if item.get('source_origin')=='manual_integration' else 'ai',item,'page_missing')
                    continue
                self._add_source(db,lot,item['page_ref'],'history',
                                 'manual' if item.get('source_origin') in ('manual_integration','human_observation') or (item.get('source') or {}).get('type')=='human' else 'ai',item)
            if ai:
                views=canonical_views(docs)
                for page in ai['pages']:
                    payload=dict(schema=ai['schema'],source=ai['source'],pages=[page])
                    try:
                        self._insert_ai(db,lot,payload,docs,views=views)
                    except ValueError:
                        self._detach(db,lot,parsed['generation'],page['page_ref'],'ai','ai',payload,'invalid_or_stale_ai')
            for ref,review in reviews.items():
                if ref in refs:
                    self._add_source(db,lot,ref,'review','manual',review)
                else:
                    self._detach(db,lot,parsed['generation'],ref,'review','manual',review,'page_missing')
            insert_seconds=perf_counter()-inserted
            result=self._rebuild(db,lot,workers=workers,originals=docs,executor=executor)
            saved_coverage_intake.inspect_new(db, incoming)
            result['timings'].update(import_read=round(read_seconds,3),import_sources=round(insert_seconds,3),total=round(perf_counter()-started,3))
            revision = self._record(db,'import',lot,detail={'generation':parsed['generation']})
            return dict(revision=revision,**result)

    def _insert_ai(self, db, lot, payload, docs, *, views=None, activate=True):
        validate_review(payload,canonical_views(docs) if views is None else views)
        refs = [p['page_ref'] for p in payload['pages']]
        if len(set(refs)) != len(refs):
            raise ValueError('Duplicate AI page')
        ids = []
        for page in payload['pages']:
            ref = page['page_ref']
            lineage = predecessor(page, payload['source'])
            if lineage:
                prior = db.execute("SELECT payload FROM sources WHERE id=? AND lot=? AND ref=? AND kind='ai'",
                                   (lineage['source_id'], lot, ref)).fetchone()
                if lineage['lot'] != lot or not prior or json.loads(prior[0]) != lineage['previous']:
                    raise ValueError('Calendar predecessor is not a recorded source of this page')
            existing = db.execute("SELECT 1 FROM sources WHERE lot=? AND ref=? AND kind='ai' AND active=1",(lot,ref)).fetchone()
            ids.append(self._add_source(db,lot,ref,'ai','ai',
                        dict(schema=payload['schema'],source=payload['source'],pages=[page]),active=activate and not existing))
        return ids

    def stage_ai(self, lot, payload, *, ingest):
        """Validate an authorized reading and stage it for explicit activation."""
        with self.transaction(write=ingest) as db:
            self._require_projection(db, lot)
            docs, _ = self._baseline(db, lot)
            if not ingest:
                validate_review(payload, canonical_views(docs))
                return 0
            before = db.total_changes
            ids = self._insert_ai(db, lot, payload, docs, activate=False)
            persisted = db.total_changes - before
            if persisted:
                self._record(db, 'stage_ai', lot, detail={'sources': ids})
            return persisted

    def import_ai(self, lot, payload, *, expected=None, scope_receipts=None, approved_scope_digests=frozenset()):
        """For already authorized/routed AI payloads; CLI enforces package routing."""
        with self.transaction(write=True) as db:
            self._check(db,expected)
            self._require_projection(db,lot)
            docs,_ = self._baseline(db,lot)
            ids = self._insert_ai(db,lot,payload,docs)
            if scope_receipts:
                for ident, reading in zip(ids, payload["pages"], strict=True):
                    receipt = scope_receipts.get(reading["page_ref"])
                    if receipt is not None:
                        bind_review_scope(db, ident, reading, receipt, approved_scope_digests)
            for doc in {self._doc(db,lot,p['page_ref']) for p in payload['pages']}:
                self._project(db,lot,self._compose(db,lot,doc=doc))
            revision = self._record(db,'import_ai',lot,detail={'sources':ids})
            return dict(revision=revision,sources=ids)

    def sources(self, lot):
        with self.transaction() as db:
            return self._sources(db,lot)

    @staticmethod
    def _page(result, ref):
        for doc in result['documents']:
            for page in doc['pages']:
                if page['page_ref']==ref:
                    return page
        raise KeyError('Unknown page')

    def _parsed_page(self, db, lot, ref):
        row=db.execute('SELECT payload FROM pages WHERE lot=? AND ref=?',(lot,ref)).fetchone()
        if row is None:
            raise KeyError('Unknown page')
        page=json.loads(row[0])
        for table,field in (('parsed_entities','entities'),('parsed_gaps','gaps')):
            page[field]=[json.loads(r[0]) for r in db.execute(
                f'SELECT payload FROM {table} WHERE lot=? AND ref=? ORDER BY ordinal',(lot,ref))]
        return page

    def _page_sources(self, db, lot, ref):
        return [dict(row,payload=json.loads(row['payload']),active=bool(row['active']))
                for row in db.execute('SELECT * FROM sources WHERE lot=? AND ref=? ORDER BY rowid',(lot,ref))]

    def _cached_page(self, db, lot, ref):
        self._require_projection(db,lot)
        row=db.execute('SELECT payload FROM detail_projection WHERE lot=? AND ref=?',(lot,ref)).fetchone()
        if row is None:
            raise ValueError('Missing detail projection; run workspace refresh')
        result=json.loads(zlib.decompress(row[0]))
        return dict(result,revision=self._revision(db),parsed=self._parsed_page(db,lot,ref),
                    sources=self._page_sources(db,lot,ref))

    def _read_page(self, db, lot, ref, profile=Profile()):
        if profile==Profile():
            return self._cached_page(db,lot,ref)
        return self._page_result(db,lot,ref,self._compose(db,lot,profile,doc=self._doc(db,lot,ref)),profile)

    def _page_result(self, db, lot, ref, result, profile=Profile()):
        page = self._page(result,ref)
        parsed = self._parsed_page(db,lot,ref)
        local = self._page_sources(db,lot,ref)
        history = [s['payload'] for s in enabled_sources(local, profile) if s['kind']=='history']
        decisions = [d for d in result['decisions'] if d['page_ref']==ref]
        # Return the same JSON-compatible representation as the compressed cache.
        detail=json.loads(dump(page_detail(page,decisions,history)))
        return dict(**detail,revision=self._revision(db),parsed=parsed,sources=local)

    def page(self, lot, ref, profile=Profile()):
        with self.transaction() as db:
            self._require_projection(db,lot)
            return self._read_page(db,lot,ref,profile)

    def set_period(self, lot, ref, period, *, expected=None):
        with self.transaction() as db:
            self._check(db,expected)
            self._require_projection(db,lot)
            doc = self._doc(db,lot,ref)
            docs,_ = self._baseline(db,lot,doc)
            original = self._page({'documents':docs},ref)
            before = self._compose(db,lot,doc=doc)
            local = [s['payload'] for s in self._sources(db,lot,doc)
                     if s['ref']==ref and s['active'] and s['kind']=='history']
            item = prepare_period(original,self._page(before,ref),local,period)
            snapshot_revision = self._revision(db)
        with self.transaction(write=True,interactive=True) as db:
            self._check_edit_snapshot(db,lot,ref,doc,snapshot_revision)
            ident = self._add_source(db,lot,ref,'history','manual',item)
            db.execute('UPDATE sources SET active=1 WHERE id=?',(ident,))
            after = self._compose(db,lot,doc=doc)
            self._project(db,lot,after)
            result = self._page_result(db,lot,ref,after)
            result['revision'] = self._record(db,'set_period',lot,ident)
            result['source_id'] = ident
            result['ready_delta'] = after['report']['ready_events']-before['report']['ready_events']
            return result

    def _remove_manual(self, db, lot, source):
        if source['origin']!='manual' or source['kind']=='ai':
            raise ValueError('Only manual integrations can be deleted')
        db.execute('DELETE FROM sources WHERE lot=? AND id=?',(lot,source['id']))
        self._record(db,'delete_manual_source',lot,source['id'],{'ref':source['ref']})

    def _manual_source(self, db, lot, ref, source_id):
        source=next((s for s in self._page_sources(db,lot,ref) if s['id']==source_id),None)
        if not source or source['origin']!='manual' or source['kind']=='ai':
            raise ValueError('Only manual integrations can be edited or deleted')
        return source

    def _dependency_status(self, db, lot, doc, result):
        # Check both legacy proposals and revisions over composed entities.
        from core.integration.service import reconcile
        from core.workspace.period_recovery import derive_period_recovery, derive_row_recovery
        docs,_=self._baseline(db,lot,doc)
        history=[s['payload'] for s in self._sources(db,lot,doc)
                 if s['active'] and s['kind']=='history' and not s['payload'].get('workspace_after_ai')]
        history+=derive_period_recovery(docs,history)
        history+=derive_row_recovery(docs,history)
        status={('proposal',i['proposal_id']):i['status']
                for i in reconcile(canonical_views(docs),history) if i.get('proposal_id')}
        for document in result['documents']:
            for page in document['pages']:
                for item in page.get('entity_revisions',[]):
                    status['revision',item['revision_id']]=item['status']
        return status

    @staticmethod
    def _check_manual_dependencies(before, after, removed):
        valid={'active','redundant','superseded'}
        blocked=[key[1] for key,status in before.items()
                 if key not in removed and status in valid and key in after and after[key] not in valid]
        # Derived recovery proposals may disappear with their source period.
        # Persisted dependent proposals remain present and are checked above.
        if blocked:
            raise ManualDependencyError(blocked)

    def delete_manual_sources(self, lot, ref, source_id=None, *, expected=None):
        """Remove one manual source or all manual sources on exactly one page."""
        with self.transaction(write=True,interactive=True) as db:
            self._check(db,expected)
            self._require_projection(db,lot)
            doc=self._doc(db,lot,ref)
            if source_id is not None and (not isinstance(source_id,str) or not source_id):
                raise ValueError('Source ID required')
            targets=([self._manual_source(db,lot,ref,source_id)] if source_id is not None
                     else [s for s in self._page_sources(db,lot,ref) if s['origin']=='manual' and s['kind']!='ai'])
            before=self._compose(db,lot,doc=doc)
            if not targets:
                return self._page_result(db,lot,ref,before)
            return self._delete_manual_in_transaction(db,lot,ref,doc,targets,before)

    def _delete_manual_in_transaction(self, db, lot, ref, doc, targets, before):
        status=self._dependency_status(db,lot,doc,before)
        removed={(kind,s['payload'][key]) for s in targets
                 for kind,key in (('revision','revision_id'),('proposal','proposal_id')) if s['payload'].get(key)}
        for source in targets:
            self._remove_manual(db,lot,source)
        after=self._compose(db,lot,doc=doc)
        self._check_manual_dependencies(status,self._dependency_status(db,lot,doc,after),removed)
        self._project(db,lot,after)
        return self._page_result(db,lot,ref,after)

    def _replace_manual_payload(self, db, lot, source, payload):
        # Preserve replay order and the semantic revision identity (CREATE IDs
        # depend on it), but refresh the content-addressed source ID.
        ident=fingerprint([lot,source['ref'],source['kind'],payload])
        if ident!=source['id'] and db.execute('SELECT 1 FROM sources WHERE id=?',(ident,)).fetchone():
            raise ValueError('Equivalent manual integration already exists')
        db.execute('UPDATE sources SET id=?,payload=? WHERE lot=? AND id=?',
                   (ident,dump(payload),lot,source['id']))
        self._record(db,'edit_manual_source',lot,ident,{'ref':source['ref'],'previous_id':source['id']})
        return ident

    def _edit_manual_event_source(self, db, lot, ref, doc, source, changes, reason, before, gap_confirmation=None):
        from core.integration.revision_values import validate_changes
        from core.events.extraction.versioning import utc_now
        item=source['payload']
        if not source['active'] or not item.get('workspace_after_ai') or item.get('operation')!='ENTITY_REVISION' or item.get('action') not in ('CREATE','UPDATE','DELETE'):
            raise ValueError('Unsupported manual event source')
        if not isinstance(reason,str) or not reason.strip() or len(reason)>4000 or not isinstance(changes,dict):
            raise ValueError('Explicit manual reason required')
        if item['action']=='DELETE':
            if changes:
                raise ValueError('Exclusion has no editable attributes')
            values={}
        else:
            values={**item['changes'],**changes}
            validate_changes(values)
            if item['action']=='CREATE' and not all(values.get(k) for k in ('date','time','direction')):
                raise ValueError('Complete punch required')
        status=self._dependency_status(db,lot,doc,before)
        replacement={**item,'changes':values,'reason':reason.strip(),'accepted_at':utc_now()}
        if gap_confirmation:replacement['gap_confirmation']=gap_confirmation
        self._replace_manual_payload(db,lot,source,replacement)
        after=self._compose(db,lot,doc=doc)
        applied=next((i for i in self._page(after,ref).get('entity_revisions',[])
                      if i['revision_id']==item['revision_id']),None)
        if not applied or applied['status']!='active':
            raise ValueError('Manual revision rejected')
        self._check_attached_confirmation(self._page(after,ref),replacement)
        self._check_manual_dependencies(status,self._dependency_status(db,lot,doc,after),set())
        self._project(db,lot,after)
        return self._page_result(db,lot,ref,after)

    def edit_manual_source(self, lot, ref, source_id, changes, *, expected=None):
        """Edit supported manual source types, without touching AI or Parsed."""
        from core.events.extraction.versioning import utc_now
        from core.integration.service import reconcile
        from core.integration.validation import prepare
        from core.semantic.page_classification import is_classification
        if not isinstance(changes,dict):
            raise ValueError('Invalid manual edit')
        with self.transaction(write=True,interactive=True) as db:
            self._check(db,expected)
            self._require_projection(db,lot)
            source=self._manual_source(db,lot,ref,source_id)
            if not source['active']:
                raise ValueError('Inactive legacy sources can only be deleted')
            doc=self._doc(db,lot,ref)
            before=self._compose(db,lot,doc=doc)
            item=source['payload']
            from core.workspace.manual_evidence import OBSERVATION,ROW,validate_observation
            if item.get('operation') in (OBSERVATION,ROW):
                reason=changes.get('reason',item.get('reason',''))
                if item['operation']==OBSERVATION:
                    if set(changes)-{'attributes','reason'}:raise ValueError('Invalid observation edit')
                    values={**item['changes'],**changes.get('attributes',{})}
                    validate_observation(item['action'],values,reason)
                else:
                    from core.integration.revision_values import validate_changes
                    if set(changes)-{'date','reason'}:raise ValueError('Invalid row date edit')
                    values={'date':changes.get('date',item['changes']['date'])};validate_changes(values)
                    if not values['date'] or not isinstance(reason,str) or not reason.strip() or len(reason)>4000:raise ValueError('Explicit manual date and reason required')
                replacement={**item,'changes':values,'reason':reason.strip(),'accepted_at':utc_now()}
                return self._save_evidence(db,lot,ref,doc,before,replacement,source)
            if item.get('operation')=='ENTITY_REVISION':
                if set(changes)-{'attributes','reason'}:
                    raise ValueError('Invalid event edit')
                return self._edit_manual_event_source(db,lot,ref,doc,source,changes.get('attributes',{}),
                    changes.get('reason',item.get('reason','')),before)
            status=self._dependency_status(db,lot,doc,before)
            # Temporarily omit the edited source when deriving replacement
            # evidence; rollback restores it if any check fails.
            db.execute('UPDATE sources SET active=0 WHERE id=?',(source_id,))
            baseline=self._compose(db,lot,doc=doc)
            page=self._page(baseline,ref)
            if source['kind']=='review' and is_classification(item):
                if set(changes)-{'state','reason'}:
                    raise ValueError('Invalid classification edit')
                replacement=prepare_classification(page,changes.get('state',item['state']),
                                                   changes.get('reason',item.get('reason','')))
            elif item.get('manual_page_period') or item.get('manual_row_date'):
                if set(changes)!={'date'}:
                    raise ValueError('Date required')
                original=self._parsed_page(db,lot,ref)
                local=[s['payload'] for s in self._page_sources(db,lot,ref) if s['active'] and s['kind']=='history']
                if item.get('manual_page_period'):
                    replacement=prepare_period(original,page,local,changes['date'])
                else:
                    view=page['integration_context']
                    target=item['target']
                    info=view['targets'].get(target)
                    if not info or info['kind']!='date' or not info.get('line') or view['page'].get('source_mismatch') or not view['page'].get('source_digest'):
                        raise ValueError('Unverified row date target')
                    replacement=prepare(dict(page_ref=ref,revision=view['revision'],target=target,date=changes['date'],
                        time='',direction='',bbox='',depends_on=''),view,info)
                    replacement.update(source_origin='manual_integration',manual_row_date=True,accepted_at=utc_now(),
                        proposal_id=fingerprint(['manual-row-date',ref,view['revision'],target,changes['date']]))
                    evaluated=reconcile({ref:view},local+[replacement])
                    if evaluated[-1]['status']!='active':
                        raise ValueError('Row date conflicts with existing evidence')
            else:
                raise ValueError('Unsupported legacy source edit')
            ident=self._replace_manual_payload(db,lot,source,replacement)
            db.execute('UPDATE sources SET active=1 WHERE id=?',(ident,))
            after=self._compose(db,lot,doc=doc)
            new_status=self._dependency_status(db,lot,doc,after)
            if replacement.get('proposal_id') and new_status.get(('proposal',replacement['proposal_id'])) not in ('active','redundant'):
                raise ValueError('Manual proposal rejected')
            self._check_manual_dependencies(status,new_status,{('proposal',item.get('proposal_id'))})
            self._project(db,lot,after)
            return self._page_result(db,lot,ref,after)

    def set_active(self, lot, source_id, active, *, expected=None, replace=False):
        if type(active) is not bool or type(replace) is not bool:
            raise ValueError('Boolean active required')
        with self.transaction(write=True,interactive=True) as db:
            self._check(db,expected)
            self._require_projection(db,lot)
            row = db.execute('SELECT ref,active,kind,origin FROM sources WHERE lot=? AND id=?',(lot,source_id)).fetchone()
            if row is None:
                raise KeyError('Unknown source')
            doc = self._doc(db,lot,row['ref'])
            if row['origin']=='manual':
                if active:
                    raise ValueError('Manual integrations cannot be reactivated')
                source=self._manual_source(db,lot,row['ref'],source_id)
                return self._delete_manual_in_transaction(db,lot,row['ref'],doc,[source],self._compose(db,lot,doc=doc))
            if bool(row['active']) != active:
                if active and row['kind'] in ('ai','review'):
                    others = db.execute("SELECT id FROM sources WHERE lot=? AND ref=? AND kind=? AND active=1 AND id<>?",(lot,row['ref'],row['kind'],source_id)).fetchall()
                    if others and not replace:
                        raise ValueError('Multiple active AI readings' if row['kind']=='ai' else 'Multiple active page decisions; select one source')
                    for other in others:
                        db.execute('UPDATE sources SET active=0 WHERE id=?',(other[0],))
                        self._record(db,'revoke',lot,other[0],{'replacement':source_id})
                db.execute('UPDATE sources SET active=? WHERE id=?',(int(active),source_id))
                result = self._compose(db,lot,doc=doc)
                self._project(db,lot,result)
                self._record(db,'activate' if active else 'revoke',lot,source_id)
            else:
                result = self._compose(db,lot,doc=doc)
            return self._page_result(db,lot,row['ref'],result)

    def set_review(self, lot, ref, checked, *, expected=None):
        if type(checked) is not bool:
            raise ValueError('Boolean review required')
        doc,before,snapshot_revision=self._edit_snapshot(lot,ref,expected)
        with self.transaction(write=True,interactive=True) as db:
            self._check_edit_snapshot(db,lot,ref,doc,snapshot_revision)
            page=self._page(before,ref)
            if page['page_record'].get('source_mismatch'):
                raise ValueError('Source mismatch')
            for source in self._sources(db,lot,doc):
                if source['ref']==ref and source['kind']=='review' and source['active']:
                    self._remove_manual(db,lot,source)
            if checked:
                ident=self._add_source(db,lot,ref,'review','manual',reviewed_gaps(page))
                db.execute('UPDATE sources SET active=1 WHERE id=?',(ident,))
                self._record(db,'review',lot,ident)
            after=self._compose(db,lot,doc=doc)
            self._project(db,lot,after)
            return self._page_result(db,lot,ref,after)

    def _classify_page(self, db, lot, ref, doc, state, reason):
        # Shared by individual and bulk mutations. Caller owns the transaction.
        for source in self._page_sources(db,lot,ref):
            if source['kind']=='review' and source['active']:
                self._remove_manual(db,lot,source)
        before=self._compose(db,lot,doc=doc)
        if state=='AUTO':
            return before
        payload=prepare_classification(self._page(before,ref),state,reason)
        ident=self._add_source(db,lot,ref,'review','manual',payload)
        db.execute('UPDATE sources SET active=1 WHERE id=?',(ident,))
        self._record(db,'classify_page',lot,ident,{'state':state})
        return self._compose(db,lot,doc=doc)

    @staticmethod
    def _validate_page_state(state, reason):
        from core.integration.page_revisions import STATES
        if state not in ('AUTO', *STATES) or not isinstance(reason,str) or len(reason)>4000:
            raise ValueError('Invalid page classification')

    def set_page_state(self, lot, ref, state, reason='', *, expected=None):
        """Replace the active human page decision; AUTO restores composition."""
        self._validate_page_state(state,reason)
        with self.transaction(write=True,interactive=True) as db:
            self._check(db,expected)
            self._require_projection(db,lot)
            doc=self._doc(db,lot,ref)
            after=self._classify_page(db,lot,ref,doc,state,reason)
            self._project(db,lot,after)
            return self._page_result(db,lot,ref,after)

    def set_page_states(self, lot, refs, state, reason='', *, expected=None):
        """Partial batch, same evidence-bound mutation, one projection per document."""
        self._validate_page_state(state,reason)
        if (type(expected) is not int or not isinstance(refs,list) or not 1<=len(refs)<=100
                or any(not isinstance(ref,str) or not ref for ref in refs)
                or len(set(refs))!=len(refs)):
            raise ValueError('Invalid page selection')
        with self.transaction(write=True,interactive=True) as db:
            self._check(db,expected)
            self._require_projection(db,lot)
            groups=defaultdict(list)
            results={}
            for ref in refs:
                try:
                    groups[self._doc(db,lot,ref)].append(ref)
                except KeyError:
                    results[ref]=dict(ref=ref,accepted=False,reason='unknown_page')
            for doc, local in groups.items():
                after=None
                for ref in local:
                    db.execute('SAVEPOINT classify_one')
                    try:
                        candidate=self._classify_page(db,lot,ref,doc,state,reason)
                    except ValueError as exc:
                        db.execute('ROLLBACK TO classify_one')
                        reason_code=str(exc)
                        if reason_code not in ('source_mismatch','ready_events_present','no_ready_events'):
                            reason_code='classification_rejected'
                        results[ref]=dict(ref=ref,accepted=False,reason=reason_code)
                    else:
                        after=candidate
                        results[ref]=dict(ref=ref,accepted=True)
                    finally:
                        db.execute('RELEASE classify_one')
                if after is not None:
                    self._project(db,lot,after)
            return dict(revision=self._revision(db),results=[results[ref] for ref in refs])

    def profiles(self, lot):
        with self.transaction() as db:
            return {r['name']:public_settings(json.loads(r['payload']))
                    for r in db.execute('SELECT name,payload FROM profiles WHERE lot=? ORDER BY name',(lot,))}

    def save_profile(self, lot, name, values, *, expected=None):
        if not isinstance(name,str) or not name.strip() or len(name)>80 or name=='Operativo':
            raise ValueError('Invalid profile name')
        if not isinstance(values,dict) or set(values)-(SETTINGS | {'historical_ai'}) or any(type(v) is not bool for v in values.values()):
            raise ValueError('Invalid profile')
        profile=public_settings(values)
        with self.transaction(write=True,interactive=True) as db:
            self._check(db,expected)
            self._require_projection(db,lot)
            db.execute('INSERT INTO profiles VALUES(?,?,?) ON CONFLICT(lot,name) DO UPDATE SET payload=excluded.payload',(lot,name,dump(profile)))
            return dict(revision=self._record(db,'profile',lot,detail={'name':name}),profile=profile)

    def edit_event(self, lot, ref, action, changes=None, target_id=None, reason='', *, expected=None, gap_id=None):
        """Apply a human revision to the current composed entity, not its source."""
        from core.integration.revision_values import validate_changes
        from core.integration.revision_engine import OPERATION
        from core.events.extraction.versioning import utc_now
        if action not in ('CREATE','UPDATE','DELETE') or not isinstance(reason,str) or not reason.strip() or len(reason)>4000:
            raise ValueError('Explicit manual action and reason required')
        if action in ('CREATE','UPDATE'):
            validate_changes(changes)
            if action=='CREATE' and not all(changes.get(k) for k in ('date','time','direction')):
                raise ValueError('Complete punch required')
        elif changes:
            raise ValueError('Unexpected changes')
        doc,before,snapshot_revision=self._edit_snapshot(lot,ref,expected)
        with self.transaction(write=True,interactive=True) as db:
            self._check_edit_snapshot(db,lot,ref,doc,snapshot_revision)
            page=self._page(before,ref)
            view=page['integration_context']
            if view['page'].get('source_mismatch') or not view['page'].get('source_digest'):
                raise ValueError('Source not verified')
            target=next((e for e in page['entities'] if e['id']==target_id and e['type']=='event' and not e.get('excluded')),None)
            if action!='CREATE' and target is None:
                raise ValueError('Target unavailable')
            confirmation=None;clock_candidate=None
            if gap_id:
                from core.workspace.manual_evidence import correction_gap_payload,clock_candidate_payload
                if action=='CREATE':clock_candidate=clock_candidate_payload(page,gap_id,changes,reason)
                elif action=='UPDATE':confirmation=correction_gap_payload(page,gap_id,target,reason)
                else:raise ValueError('OCR correction requires a selected entity')
            # A single current manual correction is editable in place.
            # Older chained histories must be edited explicitly or reset.
            if target is not None:
                applied_ids={i['revision_id'] for i in page.get('entity_revisions',[])
                             if i.get('effective_entity_id')==target_id and i['status'] in ('active','superseded')}
                existing=[s for s in self._page_sources(db,lot,ref) if s['active'] and s['origin']=='manual'
                          and s['payload'].get('revision_id') in applied_ids and s['payload'].get('workspace_after_ai')
                          and s['payload'].get('operation')==OPERATION]
                if len(existing)==1:
                    source=existing[0]
                    if action=='UPDATE' and source['payload']['action'] in ('CREATE','UPDATE'):
                        return self._edit_manual_event_source(db,lot,ref,doc,source,changes,reason,before,confirmation)
                    if action=='DELETE' and source['payload']['action']=='CREATE':
                        return self._delete_manual_in_transaction(db,lot,ref,doc,[source],before)
                elif len(existing)>1 and action=='UPDATE':
                    raise ValueError('Edit the original manual integration from the sources panel')
            item=dict(operation=OPERATION,source_origin='manual_integration',workspace_after_ai=True,
                page_ref=ref,revision=view['revision'],source_digest=view['page']['source_digest'],
                action=action,changes=changes or {},reason=reason.strip(),accepted_at=utc_now(),
                target_id=target_id,expected_entity=fingerprint(target) if target else None)
            if confirmation:item['gap_confirmation']=confirmation
            if clock_candidate:item['clock_candidate_resolution']=clock_candidate
            item['revision_id']=fingerprint([item,self._revision(db)])
            ident=self._add_source(db,lot,ref,'history','manual',item)
            after=self._compose(db,lot,doc=doc)
            applied=next(r for r in after['report']['workspace_revisions'] if r['revision_id']==item['revision_id'])
            if applied['status']!='active':
                raise ValueError('Manual revision rejected: '+str(applied.get('conflict_reasons')))
            self._check_attached_confirmation(self._page(after,ref),item)
            self._project(db,lot,after)
            self._record(db,'event_revision',lot,ident)
            return self._page_result(db,lot,ref,after)

    def edit_observation(self, lot, ref, observation_id, action, changes=None, reason='', *, expected=None):
        """Correct or reject an individual immutable AI observation."""
        from core.workspace.manual_evidence import OBSERVATION, validate_observation
        from core.events.extraction.versioning import utc_now
        validate_observation(action,changes,reason)
        doc,before,snapshot_revision=self._edit_snapshot(lot,ref,expected)
        with self.transaction(write=True,interactive=True) as db:
            self._check_edit_snapshot(db,lot,ref,doc,snapshot_revision)
            page=self._page(before,ref); view=page['integration_context']
            if view['page'].get('source_mismatch') or not view['page'].get('source_digest'):
                raise ValueError('Source not verified')
            if not isinstance(observation_id,str) or not any(d.get('observation_id')==observation_id and d['page_ref']==ref for d in before['decisions']):
                raise ValueError('Observation unavailable or changed')
            existing=[s for s in self._page_sources(db,lot,ref) if s['active'] and s['origin']=='manual'
                      and s['payload'].get('operation')==OBSERVATION and s['payload'].get('observation_id')==observation_id]
            if len(existing)>1:raise ValueError('Conflicting manual observation decisions')
            item=dict(operation=OBSERVATION,source_origin='manual_integration',workspace_after_ai=True,
                observation_id=observation_id,page_ref=ref,revision=view['revision'],source_digest=view['page']['source_digest'],
                action=action,changes=changes or {},reason=reason.strip(),accepted_at=utc_now())
            item['revision_id']=existing[0]['payload']['revision_id'] if existing else fingerprint([item,self._revision(db)])
            return self._save_evidence(db,lot,ref,doc,before,item,existing[0] if existing else None)

    def confirm_gap(self, lot, ref, gap_id, reason='', *, expected=None, recovery_binding=None):
        """Confirm just the selected visible OCR token; do not close its page."""
        from core.workspace.manual_evidence import GAP,gap_payload,recovery_gap_payload
        from core.events.extraction.versioning import utc_now
        doc,before,snapshot_revision=self._edit_snapshot(lot,ref,expected)
        with self.transaction(write=True,interactive=True) as db:
            self._check_edit_snapshot(db,lot,ref,doc,snapshot_revision)
            page=self._page(before,ref);view=page['integration_context']
            if view['page'].get('source_mismatch') or not view['page'].get('source_digest'):
                raise ValueError('Source not verified')
            values=(gap_payload(page,gap_id,reason) if recovery_binding is None else
                    recovery_gap_payload(page,gap_id,reason,recovery_binding))
            item=dict(operation=GAP,source_origin='manual_integration',workspace_after_ai=True,page_ref=ref,
                revision=view['revision'],source_digest=view['page']['source_digest'],accepted_at=utc_now(),**values)
            item['revision_id']=fingerprint([item,self._revision(db)])
            return self._save_evidence(db,lot,ref,doc,before,item)

    def correct_row_date(self,lot,ref,target_id,day,reason='',*,expected=None,gap_id=None):
        """Correct a selected date entity and its bound events in one transaction."""
        from core.workspace.manual_evidence import ROW
        from core.integration.revision_values import validate_changes
        from core.events.extraction.versioning import utc_now
        validate_changes({'date':day})
        if not day or not isinstance(reason,str) or not reason.strip() or len(reason)>4000:
            raise ValueError('Explicit manual date and reason required')
        doc,before,snapshot_revision=self._edit_snapshot(lot,ref,expected)
        with self.transaction(write=True,interactive=True) as db:
            self._check_edit_snapshot(db,lot,ref,doc,snapshot_revision)
            page=self._page(before,ref);view=page['integration_context']
            target=next((e for e in page['entities'] if e['id']==target_id and e['type']=='date'),None)
            if not target or view['page'].get('source_mismatch') or not view['page'].get('source_digest'):
                raise ValueError('Unverified row date entity')
            existing=[s for s in self._page_sources(db,lot,ref) if s['active'] and s['origin']=='manual'
                      and s['payload'].get('operation')==ROW and s['payload'].get('target_id')==target_id]
            if len(existing)>1:raise ValueError('Conflicting row date corrections')
            item=dict(operation=ROW,source_origin='manual_integration',workspace_after_ai=True,page_ref=ref,
                revision=view['revision'],source_digest=view['page']['source_digest'],target_id=target_id,
                expected_entity=existing[0]['payload']['expected_entity'] if existing else fingerprint(target),
                changes={'date':day},reason=reason.strip(),accepted_at=utc_now())
            if existing and existing[0]['payload'].get('gap_confirmation'):item['gap_confirmation']=existing[0]['payload']['gap_confirmation']
            if gap_id:
                from core.workspace.manual_evidence import correction_gap_payload
                item['gap_confirmation']=correction_gap_payload(page,gap_id,target,reason)
            item['revision_id']=existing[0]['payload']['revision_id'] if existing else fingerprint([item,self._revision(db)])
            return self._save_evidence(db,lot,ref,doc,before,item,existing[0] if existing else None)

    def _save_evidence(self,db,lot,ref,doc,before,item,existing=None):
        status=self._dependency_status(db,lot,doc,before)
        if existing:ident=self._replace_manual_payload(db,lot,existing,item)
        else:ident=self._add_source(db,lot,ref,'history','manual',item)
        after=self._compose(db,lot,doc=doc)
        applied=next((r for r in self._page(after,ref).get('entity_revisions',[]) if r['revision_id']==item['revision_id']),None)
        if not applied or applied['status']!='active':
            raise ValueError('Manual evidence conflict: '+str((applied or {}).get('conflict_reasons')))
        self._check_attached_confirmation(self._page(after,ref),item)
        self._check_manual_dependencies(status,self._dependency_status(db,lot,doc,after),set())
        self._project(db,lot,after)
        self._record(db,'manual_evidence',lot,ident)
        return self._page_result(db,lot,ref,after)

    @staticmethod
    def _check_attached_confirmation(page,item):
        proof=item.get('clock_candidate_resolution')
        if proof and not any(g['gap_id']==proof['gap_id'] and g['status']=='RESOLVED' for g in page['gaps']):
            raise ValueError('Clock candidate evidence not resolved')
        if not item.get('gap_confirmation'):return
        confirmation=next((r for r in page.get('entity_revisions',[]) if r.get('parent_revision')==item['revision_id']),None)
        if not confirmation or confirmation['status']!='active':raise ValueError('OCR gap evidence changed; refresh Explorer')

    def scan_missing_rows(self, lot, ref, *, expected=None, recover=False, dry_run=False):
        from core.workspace.missing_row_store import scan
        return scan(self,lot,ref,expected=expected,recover=recover,dry_run=dry_run)

    def resolve_missing_row(self, lot, ref, gap_id, action, date=None, events=None, reason='', bbox=None, *, expected=None):
        from core.workspace.missing_row_store import resolve
        return resolve(self,lot,ref,gap_id,action,date,events,reason,bbox,expected=expected)

    def set_row_date(self, lot, ref, target, day, *, expected=None):
        from core.integration.validation import prepare
        from core.integration.service import reconcile
        from core.events.extraction.versioning import utc_now
        doc,before,snapshot_revision=self._edit_snapshot(lot,ref,expected)
        with self.transaction(write=True,interactive=True) as db:
            self._check_edit_snapshot(db,lot,ref,doc,snapshot_revision)
            page=self._page(before,ref)
            view=page['integration_context']
            info=view['targets'].get(target)
            if not info or info['kind']!='date' or not info.get('line') or view['page'].get('source_mismatch') or not view['page'].get('source_digest'):
                raise ValueError('Unverified row date target')
            item=prepare(dict(page_ref=ref,revision=view['revision'],target=target,date=day,time='',direction='',bbox='',depends_on=''),view,info)
            item.update(source_origin='manual_integration',manual_row_date=True,accepted_at=utc_now(),
                        proposal_id=fingerprint(['manual-row-date',ref,view['revision'],target,day]))
            local=[s['payload'] for s in self._sources(db,lot,doc) if s['ref']==ref and s['kind']=='history' and s['active']]
            old=reconcile({ref:view},local)
            evaluated=reconcile({ref:view},local+[item])
            if evaluated[-1]['status']!='active' or any(a['status']=='active' and b['status']!='active' for a,b in zip(old,evaluated[:-1])):
                raise ValueError('Row date conflicts with existing evidence')
            ident=self._add_source(db,lot,ref,'history','manual',item)
            db.execute('UPDATE sources SET active=1 WHERE id=?',(ident,))
            after=self._compose(db,lot,doc=doc)
            self._project(db,lot,after)
            self._record(db,'row_date',lot,ident)
            return self._page_result(db,lot,ref,after)

    def _detach(self, db, lot, generation, ref, kind, origin, payload, reason, active=True):
        ident=fingerprint([lot,ref,kind,payload])
        record=dict(id=ident,lot=lot,ref=ref,kind=kind,origin=origin,payload=payload,active=active)
        db.execute('INSERT OR IGNORE INTO detached_sources VALUES(?,?,?,?,?)',
                   (ident,lot,generation,reason,dump(record)))

    def detached(self, lot):
        with self.transaction() as db:
            return [dict(json.loads(r['payload']),generation=r['generation'],reason=r['reason'])
                    for r in db.execute('SELECT * FROM detached_sources WHERE lot=?',(lot,))]

    def sync_lot(self, lot, *, workers=1, force=False, executor=None):
        """Atomically advance to a new Parsed generation; quarantine changed sources."""
        self.initialize()
        with self.transaction() as db:
            row=db.execute('SELECT artifacts FROM lots WHERE id=?',(lot,)).fetchone()
            if row is None:
                raise KeyError('Lot not imported')
            root=Path(row['artifacts'])
        with run_lease(parser_lock(root)):
            parsed=current_parsed(root)
            if parsed.get('storage') != 'sqlite':
                from core.semantic.source import verify_parsed
                verify_parsed(root, parsed)
            with self.transaction(write=True) as db:
                old=json.loads(db.execute('SELECT manifest FROM lots WHERE id=?',(lot,)).fetchone()[0])
                if old['generation']==parsed['generation']:
                    return dict(revision=self._revision(db),changed=False,detached=0)
                old_hashes,new_hashes=old['document_hashes'],parsed['document_hashes']
                changed={key for key,digest in new_hashes.items() if old_hashes.get(key)!=digest}
                with progress_operation('Workspace | lettura Parsed modificati',total=len(changed)) as progress:
                    docs=[]
                    for doc in read_documents(root,'parsed',dict(parsed,document_hashes={k:new_hashes[k] for k in changed})):
                        docs.append(doc)
                        progress.advance()
                return self._replace_parsed(db, lot, old, parsed, docs, workers=workers, force=force, executor=executor)

    def _replace_parsed(self, db, lot, old, parsed, docs, *, workers=1, force=False, executor=None):
        old_hashes, new_hashes = old['document_hashes'], parsed['document_hashes']
        changed = {key for key, digest in new_hashes.items() if old_hashes.get(key) != digest}
        removed = set(old_hashes) - set(new_hashes)
        affected = (changed | removed) & set(old_hashes)
        if changed != {doc['document_id'] for doc in docs}:
            raise ValueError('Incomplete Parsed delta')
        incoming = saved_coverage_intake.incoming(self.path.parent, db, docs)
        def identity(context):
            return context['revision'],context['page'].get('source_digest')
        views={p['page_ref']:p['integration_context'] for d in docs for p in d['pages']}
        after={ref:identity(view) for ref,view in views.items()}
        preserved=[]
        detached=0
        retained=db.execute('SELECT count(*) FROM sources WHERE lot=?',(lot,)).fetchone()[0]
        from core.pipeline.completion import track_progress
        for key in track_progress(sorted(affected),total=len(affected),
                                  stage=f'Workspace | {lot} | rimozione Parsed superati'):
            sources=self._sources(db,lot,key)
            before={r['ref']:identity(json.loads(r['payload'])['integration_context']) for r in
                    db.execute('SELECT ref,payload FROM pages WHERE lot=? AND doc=?',(lot,key))} if sources else {}
            for source in sources:
                ref=source['ref']
                # Independent PDF readings are not parser-addressed revisions.
                # Preserve the immutable source only on the exact same PDF/page;
                # historical materialization re-matches it against new entities.
                same_pdf = (ref in after and after[ref][1] and before[ref][1]==after[ref][1]
                            and not views[ref]['page'].get('source_mismatch'))
                independent_ai = False
                if same_pdf and source['kind']=='ai':
                    try:
                        validate_review(source['payload'], {ref:views[ref]}, historical=True)
                        independent_ai = True
                    except (ValueError, KeyError, TypeError):
                        pass
                # History is retained as evidence, not blindly reapplied. The
                # reconciler checks current spatial/semantic anchors and page
                # overrides require exact revisions. Reviews only close gaps
                # with the exact original gap fingerprint.
                bound_history = (same_pdf and source['kind']=='history'
                    and source['payload'].get('page_ref')==ref
                    and source['payload'].get('source_digest')==after[ref][1])
                bound_review = same_pdf and source['kind']=='review'
                if (independent_ai or bound_history or bound_review
                        or (ref in after and before[ref]==after[ref] and after[ref][1])):
                    preserved.append(source)
                else:
                    self._detach(db,lot,old['generation'],ref,source['kind'],source['origin'],
                        source['payload'],'page_missing' if ref not in after else 'page_revision_changed',source['active'])
                    detached+=1
            for table in ('detail_projection','ready_projection','explorer_projection','sources','parsed_entities','parsed_gaps'):
                db.execute(f'DELETE FROM {table} WHERE lot=? AND ref IN (SELECT ref FROM pages WHERE lot=? AND doc=?)',(lot,lot,key))
            db.execute('DELETE FROM document_projection WHERE lot=? AND doc=?',(lot,key))
            db.execute('DELETE FROM pages WHERE lot=? AND doc=?',(lot,key))
            db.execute('DELETE FROM documents WHERE lot=? AND id=?',(lot,key))
        db.execute('UPDATE lots SET manifest=?,projection_policy=? WHERE id=?',(dump(parsed),POLICY,lot))
        self._insert_baseline(db,lot,docs)
        for source in preserved:
            self._add_source(db,lot,source['ref'],source['kind'],source['origin'],source['payload'],active=source['active'])
        result=self._rebuild(db,lot,workers=workers,force=force,originals=docs,executor=executor)
        saved_coverage_intake.inspect_new(db, incoming)
        revision=self._record(db,'sync_parsed',lot,detail={'previous':old['generation'],'generation':parsed['generation'],'detached':detached})
        return dict(revision=revision,changed=True,detached=detached,retained=retained-detached,
                    parsed_changed=len(changed),parsed_removed=len(removed),**result)


def sync_registered(root):
    """Sync the outermost registered Workspace, as used by the block Explorer."""
    root=Path(root).resolve()
    # Older standalone block databases can coexist with the runs-wide one.
    # Do not let a nested copy intercept synchronization of a managed lot.
    for parent in reversed(root.parents):
        ws=Workspace(parent/'.workspace.sqlite')
        if ws.path.is_file():
            lot=root.relative_to(parent).as_posix()
            if ws.has_lot(lot):
                return ws.sync_lot(lot)
    return None
