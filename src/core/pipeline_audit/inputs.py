"""Read-only adapters to exact revision-bound existing Workspace and producer journals."""
from contextlib import ExitStack
from hashlib import sha256
import json
from pathlib import Path
import sqlite3

from core.documents.pdf_sources import PDFSources
from core.pipeline.fingerprints import fingerprint
from core.punch_coverage.benchmarks.acceptance_bridge_candidate import (
    readonly,open_journals,source_page,exact_frame,bound_visual,obligation_signal,ready_events,need,
)
from core.punch_coverage.benchmarks.holdout import freeze_predictions
from core.workspace import global_parser_replay as replay
from core.workspace import expected_punch_gaps as geometry
from core.workspace import coverage_obligations as cov
from core.punch_coverage.contract import FRAME


class Inputs:
    """Short read-only consumers; existing producers remain independent."""
    def __init__(self,workspace,revision,visual,replays,obligations,geometry_db):
        self.workspace=Path(workspace);self.revision=revision
        self.visual_paths=visual;self.replay_paths=replays
        self.obligation_path=obligations;self.geo_path=geometry_db
        self.store=PDFSources(self.workspace.parent/'sources')
        self.stack=ExitStack();self.last_doc=None;self.doc_cache=None

    def __enter__(self):
        try:
            self.live=readonly(self.workspace,self.stack)
            need(self.live.execute("select value from metadata where key='revision'").fetchone()==(self.revision,),
                 'workspace_revision_mismatch')
            self.visual,self.replays,self.obligations=open_journals(self.stack,self.revision,
                self.visual_paths,self.replay_paths,self.obligation_path)
            self.geo=readonly(self.geo_path,self.stack) if self.geo_path else None
            self.geo_meta=dict(self.geo.execute('select key,value from metadata')) if self.geo else None
            if self.geo:
                need(self.geo_meta['schema']==geometry.SCHEMA and int(self.geo_meta['revision'])==self.revision
                     and self.geo_meta['producer']==geometry.producer(),'geometry_producer_mismatch')
            return self
        except BaseException:
            self.stack.close();raise

    def __exit__(self,*args):self.stack.close()

    def status(self):
        def info(d):
            return [dict(seal=x[1],complete=x[2],rows=x[3]) for x in d.values()]
        return dict(visual=info(self.visual),replay=info(self.replays),
                    geometry=self.geo_meta,
                    obligations=dict(seal=self.obligations[1],complete=self.obligations[2],rows=self.obligations[3])
                    if self.obligations else None)

    def global_complete(self):
        # require actual expected complete producer scope, not an empty all().
        return bool(self.geo and int(self.geo_meta['scanned'])==self.live.execute('select count(*) from pages').fetchone()[0] and self.visual and
                    (None in self.visual or set(self.visual)==set(cov.BLOCKS)) and
                    set(self.replays)==set(cov.BLOCKS) and self.obligations and self.obligations[2] and
                    all(x[2] for x in self.visual.values()) and all(x[2] for x in self.replays.values()))

    def documents(self,after=None,limit=None,block=None):
        """Stable keyset order facilitates caching replay documents."""
        args=after or ('','','')
        sql='select lot,doc,ref,number,payload from pages where (lot,doc,ref)>(?,?,?)'
        if block:sql+=' and lot like ?';args=(*args,block+'/%')
        sql+=' order by lot,doc,ref'
        if limit is not None:sql+=' limit ?';args=(*args,limit)
        return self.live.execute(sql,args)

    def get_parsed(self,lot,ref):
        return replay.Workspace._parsed_page(None,self.live,lot,ref)

    def replay_page(self,rep,sel,parsed,detail):
        if not rep:return 'NOT_RUN',None
        lot,doc,ref=sel['lot'],sel['doc_key'],sel['ref'];key=(lot,doc)
        if key!=self.last_doc:
            self.last_doc=key;self.doc_cache=None
            row=rep[0].execute('select status,receipt,candidate,details from documents where lot=? and doc=?',key).fetchone()
            if row:
                if row[0]!='REPLAYED':self.doc_cache=(row[0],None,None,None);return row[0],None
                receipt,candidate,details=map(replay.unpack,row[1:])
                need(receipt['publication']=='PROPOSAL_ONLY' and receipt['candidate_digest']==fingerprint(candidate)
                     and candidate['source_digest']==receipt['source_digest']==sel['source_digest'],'replay_document_identity')
                self.live.row_factory=sqlite3.Row
                try:sources=replay.Workspace._sources(None,self.live,lot,doc)
                finally:self.live.row_factory=None
                need(receipt['source_rows_digest']==fingerprint(sources),'replay_source_set_mismatch')
                receipts={r['ref']:r for r in receipt['receipts']}
                pages={p['page_ref']:p for p in candidate['pages']}
                need(len(receipts)==len(pages)==len(details),'replay_document_scope_mismatch')
                self.doc_cache=('REPLAYED',receipts,pages,details)
        if self.doc_cache is None:return 'NOT_RUN',None
        status,receipts,pages,details=self.doc_cache
        if status!='REPLAYED':return status,None
        r,p,new=receipts[ref],pages[ref],details[ref]
        old=detail['page'];eff=new['page']
        need(r['source_digest']==sel['source_digest'] and r['layout_revision']==sel['layout_revision']
             and r['baseline_detail_sha']==fingerprint(detail) and r['candidate_detail_sha']==fingerprint(new)
             and replay.delta(old,eff)==r['effective'],
             'replay_page_identity_mismatch')
        # v2 raw producer computes event_attributes before JSON round-trip;
        # anchor tuple/list equivalence can inflate semantic_changed_ids.
        # All other delta fields (literal multiplicities, IDs, canonical hashes
        # and states) must match; recompute semantic changes from persisted inputs.
        raw_delta=replay.delta(parsed,p)
        need(all(raw_delta[k]==r['parsed'][k] for k in raw_delta if k!='semantic_changed_ids'),
             'replay_parsed_literal_or_identity_delta_mismatch')
        semantic_change_discrepancy=raw_delta['semantic_changed_ids']!=r['parsed']['semantic_changed_ids']
        need(all(z['page_record'].get('source_digest')==sel['source_digest'] and
                 int(z['page_record']['page_no'])==sel['page_no'] and
                 z['geometry'].get('layout_revision')==sel['layout_revision'] for z in (p,eff)),
             'replay_candidate_identity_mismatch')
        return 'REPLAYED',dict(r,receipt_sha=fingerprint(r),parsed=raw_delta,
                             recorded_raw_semantic_changes=len(r['parsed']['semantic_changed_ids']),
                             raw_semantic_change_discrepancy=semantic_change_discrepancy,
                             parsed_events=ready_events(p),effective_events=ready_events(eff))

    def page(self,sel,record=None):
        lot,ref=sel['lot'],sel['ref']
        row=self.live.execute('select d.payload,p.doc,p.number,p.payload from pages p join detail_projection d using(lot,ref) where p.lot=? and p.ref=?',(lot,ref)).fetchone()
        need(row and row[1]==sel['doc_key'] and row[2]==sel['page_no'],'workspace_page_identity')
        raw=row[0];detail_sha=sha256(raw).hexdigest();detail=replay.unpack(raw);p=detail['page']
        need(p['geometry'].get('layout_revision')==sel['layout_revision']
             and p['page_record'].get('source_digest')==sel['source_digest'],'detail_identity_mismatch')
        if record:
            baseline=record['baseline']
            if baseline['status']=='FROZEN':
                need(dict(freeze_predictions(self.live,sel),status='FROZEN')==baseline,'baseline_snapshot_mismatch')
            if not sel.get('source_digest'):pdf_frame=None
            else:pdf_frame=source_page(sel,self.store)
            identity=exact_frame(sel,p,pdf_frame)
            source_status='VERIFIED' if pdf_frame else 'MISSING'
        else:
            identity=cov.binding(lot,ref,p);identity['frame_verified']=False
            source_status='NOT_RECHECKED_GLOBAL'
        parsed=self.get_parsed(lot,ref)
        block=lot.split('/')[0];vis=self.visual.get(block) or self.visual.get(None)
        vr=vis[0].execute('select status,detail_sha,payload from pages where lot=? and ref=?',(lot,ref)).fetchone() if vis else None
        visual_status,visual,frame_bound=bound_visual(vr,identity,detail_sha)
        # In a global census producer-bound visual evidence is potential only;
        # independent visual frame verification remains a separate gold field.
        producer_bound=bool(visual and visual.get('frame_bound') and identity.get('frame')==FRAME)
        orow=self.obligations[0].execute('select status,detail_sha,payload from pages where lot=? and ref=?',(lot,ref)).fetchone() if self.obligations else None
        signal,_,_,_=obligation_signal(orow,identity,detail_sha,frame_bound)
        obligation=replay.unpack(orow[2]) if orow else None
        geo_status='NOT_RUN';gaps=[]
        if self.geo:
            gr=self.geo.execute('select status,detail_sha from census where lot=? and ref=?',(lot,ref)).fetchone()
            if gr:
                need(gr[1]==detail_sha,'geometry_detail_mismatch');geo_status=gr[0]
                gc=self.geo.execute('select page_sha,gaps from candidate_pages where lot=? and ref=?',(lot,ref)).fetchone()
                if gc:
                    need(gc[0]==identity['page_sha'],'geometry_page_mismatch');gaps=json.loads(gc[1])
                    need(all(g['geometry_evidence']['source_digest']==sel['source_digest'] and
                             g['geometry_evidence']['layout_revision']==sel['layout_revision'] and
                             g['geometry_evidence']['effective_page_sha256']==identity['page_sha'] for g in gaps),
                         'geometry_gap_identity_mismatch')
        rep=self.replays.get(block) or self.replays.get(None)
        replay_status,replay_result=self.replay_page(rep,sel,parsed,detail)
        # Receipt addition alters the page input identity. Existing producer rows
        # stay immutable. No progress from missing rows is inferred.
        input_hash=fingerprint([detail_sha,record['gold_id'] if record else None,record['case_key'] if record else None,
                                 source_status,geo_status,fingerprint(gaps),visual_status,
                                 sha256(vr[2]).hexdigest() if vr else None,signal,
                                 sha256(orow[2]).hexdigest() if orow else None,replay_status,
                                 replay_result['receipt_sha'] if replay_result else None])
        return dict(page=p,parsed=parsed,detail_sha=detail_sha,identity=identity,
                    source_status=source_status,geo_status=geo_status,geometry=gaps,
                    visual_status=visual_status,visual=visual,visual_bound=frame_bound if record else producer_bound,
                    obligation_status=orow[0] if orow else 'NOT_RUN',obligation=obligation,
                    obligation_signal=signal,replay_status=replay_status,replay=replay_result,input_hash=input_hash)
