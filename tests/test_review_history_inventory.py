import json
from hashlib import sha256
import sqlite3
import pytest
from core.pipeline.fingerprints import fingerprint
from core.tools.review_history_inventory import (ReviewInventory, historical_binding,
                                                workspace_chunk, CATALOG_CHANNELS)

LOT = 'Blocco 1/L/artifacts'
DOC = 'runs/' + LOT + '/documents/docs/doc.json'
REF = DOC + '#p1'
OLD = 'a' * 64
NEW = 'b' * 64
GEN = 'c' * 64


def source(payload, *, kind='review', origin='manual', active=1):
    obj = dict(lot=LOT, ref=REF, kind=kind, origin=origin, payload=payload, active=active)
    return dict(obj, id=fingerprint([LOT, REF, kind, payload]))


def detached_fixture(tmp_path):
    s = source({'schema': 'nursind.page-classification.v1', 'evidence': 'd' * 64})
    row = dict(id=s['id'], lot=LOT, generation=GEN, reason='page_revision_changed', payload=json.dumps(s))
    root = tmp_path / LOT / 'parsed' / 'generations' / GEN
    (root / 'docs').mkdir(parents=True)
    rel = 'docs/' + fingerprint(DOC) + '.json'
    p = root / rel
    raw = json.dumps({'document_id': DOC, 'pages': [{'page_ref': REF, 'page_record': {
        'source_digest': OLD, 'source_mismatch': False, 'page_no': '1'}}]}).encode()
    p.write_bytes(raw)
    (root / '.complete.json').write_text(json.dumps({'generation': GEN, 'files': {rel: sha256(raw).hexdigest()}}))
    return row, p


def db_fixture(tmp_path, sources=(), detached=()):
    p = tmp_path / 'workspace.sqlite'; db = sqlite3.connect(p)
    db.executescript('''CREATE TABLE metadata(key TEXT,value INTEGER); INSERT INTO metadata VALUES('revision',7);
        CREATE TABLE sources(id TEXT,lot TEXT,ref TEXT,kind TEXT,origin TEXT,payload TEXT,active INT);
        CREATE TABLE detached_sources(id TEXT,lot TEXT,generation TEXT,reason TEXT,payload TEXT);''')
    for s in sources:
        db.execute('INSERT INTO sources VALUES (?,?,?,?,?,?,?)', (s['id'],s['lot'],s['ref'],s['kind'],s['origin'],json.dumps(s['payload']),s['active']))
    for row in detached:
        db.execute('INSERT INTO detached_sources VALUES (?,?,?,?,?)', tuple(row[k] for k in ('id','lot','generation','reason','payload')))
    db.commit(); db.close(); return p


def page(digest=OLD, ref=REF, lot=LOT):
    return dict(lot=lot, page_ref=ref, source_digest=digest, original_page=1)


def test_exact_old_generation_binding_not_current_digest(tmp_path):
    row, _ = detached_fixture(tmp_path)
    identity, proof = historical_binding(tmp_path, row)
    assert identity['source_digest'] == OLD and proof['binding'] == 'IMMUTABLE_PARSED_GENERATION'
    db = db_fixture(tmp_path, detached=[row]); inventory = ReviewInventory()
    inventory.scan_chunk(db,tmp_path,'detached_sources')
    assert inventory.summary()['counts']['historical_bindings_verified'] == 1
    assert inventory.history.diagnostic_census([page(OLD, 'alias#p1','other'), page(NEW)])['counts'] == {'PRIOR_REVIEW': 2}
    assert not inventory.history.complete


def test_historical_document_and_source_id_tamper_fail_closed(tmp_path):
    row, p = detached_fixture(tmp_path); p.write_text('{}')
    with pytest.raises(ValueError, match='historical_document_seal_mismatch'):
        historical_binding(tmp_path,row)
    db = db_fixture(tmp_path, detached=[row]); h=ReviewInventory(); h.scan_chunk(db,tmp_path,'detached_sources')
    assert h.summary()['unresolved_receipts'] == 1 and h.summary()['operational_eligible']==0
    row['id']='wrong'
    with pytest.raises(ValueError, match='historical_source_id_mismatch'):
        historical_binding(tmp_path,row)


def test_bounded_keyset_resume_and_revision_guard(tmp_path):
    s=source({'pages':[page()]},kind='ai',origin='ai'); db=db_fixture(tmp_path,sources=[s,s]); h=ReviewInventory()
    h.scan_chunk(db,tmp_path,'sources',limit=1); cp=h.checkpoint(); resumed=ReviewInventory.resume(cp)
    resumed.scan_chunk(db,tmp_path,'sources',limit=1)
    assert resumed.summary()['counts']['sources']==2 and resumed.cursor['sources']==2
    db2=sqlite3.connect(db);db2.execute("update metadata set value=8");db2.commit();db2.close()
    with pytest.raises(ValueError,match='workspace_revision_changed'):
        resumed.scan_chunk(db,tmp_path,'sources',limit=1)
    cp['payload']['revision']=8
    with pytest.raises(ValueError,match='checkpoint_digest'):
        ReviewInventory.resume(cp)


def test_exposures_and_catalog_are_verified_and_fail_closed(tmp_path):
    s=source({'pages':[page()]},kind='ai',origin='ai'); db=db_fixture(tmp_path,sources=[s]);h=ReviewInventory()
    h.scan_chunk(db,tmp_path,'sources');h.scan_chunk(db,tmp_path,'detached_sources')
    p=tmp_path/'exposures.json'; raw=json.dumps({'records':[page(NEW,'alias#p1','B')]}).encode();p.write_bytes(raw)
    digest=sha256(raw).hexdigest()
    with pytest.raises(ValueError,match='artifact_digest'):
        h.ingest_exposure(p,'invalid',receipt_id='exposure')
    h.ingest_exposure(p,digest,receipt_id='exposure')
    assert h.history.diagnostic_census([page(NEW,'different#p1','X')])['counts']=={'PRIOR_REVIEW':1}
    catalog=dict(status='ATTESTED_COMPLETE',workspace_revision=7,channels=sorted(CATALOG_CHANNELS),artifact_sha256=[digest])
    with pytest.raises(ValueError,match='catalog_attestation'):
        h.seal(db,attested_catalog=catalog,catalog_sha='other')
    # Synthetic fixture explicitly attests all channels; real bounded sample cannot.
    history=h.seal(db,attested_catalog=catalog,catalog_sha=fingerprint(catalog))
    assert history.complete and history.admit([page('e'*64,'new#p1','X')],operation='gap_closure')['counts']=={}


def test_unbound_current_manual_source_stops_even_with_catalog(tmp_path):
    s=source({'state':'closed'});db=db_fixture(tmp_path,sources=[s]);h=ReviewInventory();h.scan_chunk(db,tmp_path,'sources');h.scan_chunk(db,tmp_path,'detached_sources')
    assert h.summary()['unresolved_receipts']==1
    catalog=dict(status='ATTESTED_COMPLETE',workspace_revision=7,channels=sorted(CATALOG_CHANNELS),artifact_sha256=[])
    with pytest.raises(ValueError,match='inventory_not_complete'):
        h.seal(db,attested_catalog=catalog,catalog_sha=fingerprint(catalog))


def test_exact_current_classification_hash_binds_digest(tmp_path):
    import zlib
    from core.semantic.page_classification import evidence_identity
    page_record={'page_ref': REF, 'source_digest': OLD, 'page_no': '1', 'source_mismatch': False}
    effective=dict(page_ref=REF,page_record=page_record,integration_context={'revision':'r','page':{'source_digest':OLD}},entities=[],gaps=[])
    s=source({'schema':'nursind.page-classification.v1','state':'NON_ATTENDANCE','evidence':evidence_identity(effective)})
    db=db_fixture(tmp_path,sources=[s]); con=sqlite3.connect(db)
    con.execute('CREATE TABLE detail_projection(lot TEXT,ref TEXT,payload BLOB)')
    con.execute('INSERT INTO detail_projection VALUES (?,?,?)',(LOT,REF,zlib.compress(json.dumps({'page':effective}).encode())));con.commit();con.close()
    h=ReviewInventory();h.scan_chunk(db,tmp_path,'sources')
    assert h.summary()['counts']['current_classification_bindings_verified']==1
    assert h.summary()['unresolved_receipts']==0
    assert h.history.diagnostic_census([page(OLD,'alias#p1','other')])['counts']=={'PRIOR_REVIEW':1}
    # Altering digest without updating original evidence now fails closed.
    effective['page_record']['source_digest']=NEW;effective['integration_context']['page']['source_digest']=NEW
    con=sqlite3.connect(db);con.execute('UPDATE detail_projection SET payload=?',(zlib.compress(json.dumps({'page':effective}).encode()),));con.commit();con.close()
    new=ReviewInventory();new.scan_chunk(db,tmp_path,'sources')
    assert new.summary()['unresolved_receipts']==1


def test_diagnostic_cli_resume_and_json_without_release(tmp_path, capsys):
    from core.tools.review_history_inventory_cli import main
    s=source({'pages':[page()]},kind='ai',origin='ai'); db=db_fixture(tmp_path,sources=[s])
    out=tmp_path/'diagnostic'; args=['--workspace',str(db),'--runs',str(tmp_path),'--out',str(out),'--max-chunks','1','--chunk-size','1','--max-receipts','0','--pause-seconds','0']
    assert main(args)==0
    assert 'release=BLOCKED' in capsys.readouterr().out
    assert main(args+['--resume','--json'])==0
    report=json.loads(capsys.readouterr().out)
    assert report['publication']=='DIAGNOSTIC_ONLY' and report['operational_eligible']==0
    assert json.loads((out/'checkpoint.json').read_text())['sha256']


def test_legacy_sealed_gold_decimal_string_page(tmp_path):
    p=tmp_path/'gold.json'; raw=json.dumps({'records':[{'source_digest':OLD,'page_no':'1','classification':'ATTENDANCE'}]}).encode();p.write_bytes(raw)
    h=ReviewInventory();h.ingest_exposure(p,sha256(raw).hexdigest(),receipt_id='m5-gold')
    assert h.summary()['unresolved_receipts']==0
    assert h.history.diagnostic_census([page(OLD,'alias#p1','other')])['counts']=={'PRIOR_REVIEW':1}
