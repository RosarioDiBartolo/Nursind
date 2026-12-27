"""Analyze sidecar contract: resumable, exact receipt binding and no canonical mutations."""
import json
import sqlite3
import zlib
from core.pipeline.fingerprints import fingerprint
from core.workspace.analyze_documents import execute,read_db,block_dir,unpack_payload,pack_payload


def evaluator(parsed,effective,*,layout=None):
    assert parsed['page_ref']==effective['page_ref']
    return {'status':'OBSERVED','searches':[{'status':'candidate','search_id':'x'}], 'candidates':[{'candidate_id':'x'}], 'gaps':[], 'stop_reasons':[], 'confidence':{'coverage':'UNDETERMINED'}}


def fixture(path):
    db=sqlite3.connect(path)
    db.executescript('''CREATE TABLE metadata(key,value);INSERT INTO metadata VALUES('schema',1),('revision',5);
      CREATE TABLE lots(id,manifest);CREATE TABLE pages(lot,ref,doc,payload);CREATE TABLE document_projection(lot,doc,composition_key,projection_key);
      CREATE TABLE detail_projection(lot,ref,payload);CREATE TABLE parsed_entities(lot,ref,ordinal,payload);CREATE TABLE parsed_gaps(lot,ref,ordinal,payload);
      CREATE TABLE sources(lot,ref,id);CREATE TABLE ready_projection(lot,ref,entity_id,payload);''')
    data={}
    for block in ('Blocco 1','Blocco 2-input'):
        lot=block+'/Test/artifacts';db.execute('INSERT INTO lots VALUES(?,?)',(lot,'{}'))
        for n in range(2):
            doc=f'{lot}/doc{n}';ref=doc+'#p1';layout={'words':[], 'width':500,'height':700}
            page={'page_ref':ref,'geometry':{'layout_revision':fingerprint(layout)},'integration_context':{'page':{'source_digest':'a'*64},'spatial_context':layout},'entities':[],'gaps':[]}
            raw={k:v for k,v in page.items() if k not in ('entities','gaps')}
            db.execute('INSERT INTO pages VALUES(?,?,?,?)',(lot,ref,doc,json.dumps(raw)))
            db.execute('INSERT INTO document_projection VALUES(?,?,?,?)',(lot,doc,'c'+str(n),'p'+str(n)))
            db.execute('INSERT INTO detail_projection VALUES(?,?,?)',(lot,ref,zlib.compress(json.dumps({'page':page}).encode())))
            data[lot,ref]=page
    db.commit();db.close();return data


def test_resumable_sealed_sidecar(tmp_path):
    workspace=tmp_path/'ws.sqlite';fixture(workspace);before=workspace.read_bytes()
    r=execute(workspace,tmp_path,'Blocco 1',evaluator=evaluator,receipt_adapter=lambda **kw:[],max_pages=1)
    assert r['status']=='PAUSED_BUDGET' and r['done']==1
    r2=execute(workspace,tmp_path,'Blocco 1',evaluator=evaluator,receipt_adapter=lambda **kw:[],resume=True)
    assert r2['job_id']==r['job_id'] and r2['done']==2 and r2['status']=='COMPLETE_WITH_HOLD'
    with read_db(block_dir(tmp_path,'Blocco 1')/'analysis.sqlite') as db:
        assert db.execute('select count(*) from iterations').fetchone()[0]==2
        for i in db.execute('select * from iterations'):
            ids=[]
            for e in db.execute('select * from evidence where job_id=? and lot=? and ref=? and iteration=?',(i['job_id'],i['lot'],i['ref'],i['iteration'])):
                assert fingerprint([e['kind'],unpack_payload(e['payload_json'])])==e['evidence_id'];ids.append(e['evidence_id'])
            assert fingerprint({'summary':json.loads(i['summary_json']),'evidence_ids':sorted(ids)})==i['output_digest']
    assert workspace.read_bytes()==before


def test_receipt_iteration_and_stale_document(tmp_path):
    workspace=tmp_path/'ws.sqlite';data=fixture(workspace)
    execute(workspace,tmp_path,'Blocco 2-input',evaluator=evaluator,receipt_adapter=lambda **kw:[],max_pages=1)
    from core.workspace.geometry_recovery import predecessor
    with read_db(workspace) as live:
        lot,ref=next(k for k in data if k[0].startswith('Blocco 2-input/'))
        effective=data[lot,ref];receipt=dict(lot=lot,page_ref=ref,source_digest='a'*64,layout_revision=effective['geometry']['layout_revision'],page_sha=fingerprint(effective),predecessor=predecessor(live,lot,ref),receipt_sha256='b'*64,status='proposal')
    with sqlite3.connect(workspace) as db:
        db.execute("UPDATE metadata SET value=6 WHERE key='revision'")
        db.execute("UPDATE document_projection SET projection_key='new' WHERE doc LIKE '%doc1' AND lot LIKE 'Blocco 2-input/%'")
    adapter=lambda **kw:[receipt]
    r2=execute(workspace,tmp_path,'Blocco 2-input',evaluator=evaluator,receipt_adapter=adapter,resume=True)
    assert r2['counts']=={'HOLD':1,'STALE':1}
    with read_db(block_dir(tmp_path,'Blocco 2-input')/'analysis.sqlite') as db:
        assert db.execute("select count(*) from evidence where kind='recovery_receipt'").fetchone()[0]==1
        assert db.execute('select count(*) from iterations').fetchone()[0]==2
    execute(workspace,tmp_path,'Blocco 2-input',evaluator=evaluator,receipt_adapter=adapter,resume=True)
    with read_db(block_dir(tmp_path,'Blocco 2-input')/'analysis.sqlite') as db:
        assert db.execute('select count(*) from iterations').fetchone()[0]==2



def test_region_dedup_never_closes_gap():
    from core.workspace.analyze_documents import recovery_requests
    a=dict(search_id='a',recovery_bbox=[.1,.2,.3,.4],word_indices=[7],gap_ids=['ocr'],candidate_ids=['c'],reason='low_ocr_confidence',proposed_strategies=['reread_region'])
    b=dict(a,search_id='b',gap_ids=['expected'],reason='suspected_unrecognized_punch')
    r=recovery_requests({'searches':[a,b]},{'source_digest':'s','layout_revision':'l'})
    assert len(r)==1 and set(r[0]['gap_ids'])=={'ocr','expected'} and set(r[0]['reason_codes'])=={'low_ocr_confidence','suspected_unrecognized_punch'} and r[0]['state']=='PROPOSAL_ONLY'


def test_payload_compression_and_roundtrip():
    payload={"searches":[{"status":"no_token_found","id":i,"words":[1,2,3]}for i in range(1000)]}
    packed=pack_payload(payload)
    assert isinstance(packed,bytes) and len(packed)<len(json.dumps(payload)) and unpack_payload(packed)==payload
