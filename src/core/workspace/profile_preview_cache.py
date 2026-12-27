"""Bounded private read-only snapshot previews. Production projections are untouched."""
from dataclasses import asdict
from pathlib import Path
from threading import RLock, Thread
from contextlib import closing
import json
import logging
import sqlite3
import uuid
from core.pipeline.fingerprints import fingerprint
from core.workspace.composition import Profile, enabled_sources
from core.workspace.projection import POLICY
from core.workspace.profile_projection import project_preview_document
from core.workspace.page_state_storage import enabled

logger=logging.getLogger(__name__)


class ProfilePreviewCache:
    def __init__(self,root):
        self.root=Path(root).resolve();self.lock=RLock();self.running=None;self.completed={};self.failed={}

    def attach(self,workspace,db,lots,revision,profile):
        if profile==Profile(): return None
        stat=workspace.path.stat()
        scope=fingerprint([str(workspace.path.resolve()),stat.st_ino,getattr(stat,'st_birthtime_ns',stat.st_ctime_ns),sorted(lots),asdict(profile),POLICY,enabled(db)])
        key=fingerprint([scope,revision]);path=self.root/(key+'.sqlite')
        with self.lock:
            if key in self.completed and path.is_file():
                db.execute('ATTACH DATABASE ? AS preview',(path.as_uri()+'?mode=ro',))
                entry=self.completed.pop(key);self.completed[key]=entry
                return dict(status='ready',key=key,workspace_revision=revision,**self.completed[key]['stats'])
            if key in self.failed:return dict(status='failed',key=key,workspace_revision=revision)
            if self.running is None:
                self.root.mkdir(parents=True,exist_ok=True)
                prior=next((v['path'] for v in reversed(list(self.completed.values())) if v['scope']==scope and v['path'].is_file()),None)
                self.running=dict(key=key,done=0,total=None)
                Thread(target=self._build,args=(workspace,tuple(sorted(lots)),revision,profile,scope,key,path,prior),daemon=True,name='profile-preview').start()
            running=self.running
            return dict(status='pending',key=key,workspace_revision=revision,queued=running['key']!=key,done=running['done'] if running['key']==key else 0,total=running['total'] if running['key']==key else None)

    def _build(self,workspace,lots,revision,profile,scope,key,path,prior):
        staged=self.root/(key+'.'+uuid.uuid4().hex+'.tmp')
        stats=dict(documents=0,pages=0,reused=0,composed=0)
        try:
            logger.info('Workspace profile preview started | revision=%s | lots=%s',revision,len(lots))
            with workspace.transaction() as db, closing(sqlite3.connect(staged.as_uri(),uri=True)) as out:
                if workspace._revision(db)!=revision:raise ValueError('Preview revision changed before start')
                for lot in lots:workspace._require_projection(db,lot)
                out.executescript('''CREATE TABLE preview_projection(lot,ref,stage,payload,ready,open_gaps,ai_missing,period_eligible,PRIMARY KEY(lot,ref,stage));
                CREATE TABLE document_keys(lot,doc,identity,PRIMARY KEY(lot,doc)); CREATE TABLE document_rows(lot,doc,ref,PRIMARY KEY(lot,doc,ref)); CREATE INDEX preview_lot ON preview_projection(lot,stage);''')
                if prior is not None:out.execute('ATTACH DATABASE ? AS previous',(prior.as_uri()+'?mode=ro',))
                plans=[]
                for lot in lots:
                    manifest=json.loads(db.execute('SELECT manifest FROM lots WHERE id=?',(lot,)).fetchone()[0]);plans.extend((lot,doc,digest) for doc,digest in sorted(manifest['document_hashes'].items()))
                with self.lock:self.running['total']=len(plans)
                for lot,doc,digest in plans:
                    all_sources=workspace._sources(db,lot,doc);sources=list(enabled_sources(all_sources,profile));production=list(enabled_sources(all_sources,Profile()))
                    identity=fingerprint([POLICY,digest,asdict(profile),[s['id'] for s in all_sources],
                                          [s['id'] for s in sources]])
                    old=prior is not None and out.execute('SELECT 1 FROM previous.document_keys WHERE lot=? AND doc=? AND identity=?',(lot,doc,identity)).fetchone()
                    if old:
                        rows=list(out.execute("SELECT p.* FROM previous.document_rows d JOIN previous.preview_projection p ON p.lot=d.lot AND p.ref=d.ref WHERE d.lot=? AND d.doc=?",(lot,doc)))
                    elif profile.adjacent_recovery and profile.period_recovery and [s['id'] for s in sources]==[s['id'] for s in production]:
                        rows=list(db.execute("SELECT e.* FROM pages p JOIN explorer_projection e ON e.lot=p.lot AND e.ref=p.ref AND e.stage='effective' WHERE p.lot=? AND p.doc=?",(lot,doc)))
                    else:rows=project_preview_document(workspace,db,lot,doc,profile,sources)['rows']
                    if old or (profile.adjacent_recovery and profile.period_recovery and [s['id'] for s in sources]==[s['id'] for s in production]):stats['reused']+=1
                    else:stats['composed']+=1
                    expected=db.execute('SELECT count(*) FROM pages WHERE lot=? AND doc=?',(lot,doc)).fetchone()[0]
                    if len(rows)!=expected:raise ValueError('Incomplete preview document')
                    out.executemany('INSERT INTO preview_projection VALUES (?,?,?,?,?,?,?,?)',rows);out.executemany('INSERT INTO document_rows VALUES (?,?,?)',((lot,doc,row[1]) for row in rows));out.execute('INSERT INTO document_keys VALUES (?,?,?)',(lot,doc,identity));stats['pages']+=len(rows);stats['documents']+=1
                    with self.lock:self.running['done']=stats['documents']
                out.commit()
            staged.replace(path)
            logger.info('Workspace profile preview ready | revision=%s | stats=%s',revision,stats)
            with self.lock:
                self.completed[key]=dict(path=path,scope=scope,stats=stats)
                while len(self.completed)>2:
                    oldest=next(iter(self.completed));old=self.completed.pop(oldest)['path']
                    try:old.unlink(missing_ok=True)
                    except OSError:pass
                keep={v['path'] for v in self.completed.values()}
                for old in self.root.glob('*.sqlite'):
                    if old not in keep and len(old.stem)==64 and all(c in '0123456789abcdef' for c in old.stem):
                        try:old.unlink(missing_ok=True)
                        except OSError:pass
        except Exception:
            logger.exception('Workspace profile preview failed')
            with self.lock:
                self.failed[key]=True
                while len(self.failed)>16:self.failed.pop(next(iter(self.failed)))
        finally:
            staged.unlink(missing_ok=True)
            with self.lock:self.running=None
