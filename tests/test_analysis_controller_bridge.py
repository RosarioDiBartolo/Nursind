import json
from core.pipeline.fingerprints import file_digest, fingerprint
from core.workspace import analysis_controller_bridge as bridge
from core.workspace.analysis_reanalysis_bridge import decode, read_db
from test_analysis_reanalysis_bridge import base_fixture


def test_bridge_no_proof_durable_and_idempotent(tmp_path):
    workspace,base,_=base_fixture(tmp_path)
    before=workspace.read_bytes();base_before=base.read_bytes();target=base.with_name('controller.sqlite')
    preview=bridge.execute(workspace,tmp_path,'Blocco 1',dry_run=True)
    assert preview['processed']==1 and preview['canonical_changes']==0 and not target.exists()
    result=bridge.execute(workspace,tmp_path,'Blocco 1')
    assert result['processed']==1
    with read_db(target) as db:
        row=db.execute('SELECT * FROM states').fetchone();state=decode(row['state_json'])
        assert state['state_sha256']==row['state_sha256'] and state['status']=='STOPPED' and not state['virtual_clocks']
        assert not state['next_requests'] and state['coverage_complete'] is False
    assert bridge.execute(workspace,tmp_path,'Blocco 1')['counts']=={'ALREADY_RECORDED':1}
    assert workspace.read_bytes()==before and base.read_bytes()==base_before


def test_bundle_external_pin_crop_and_scope(tmp_path):
    import pytest
    root=tmp_path/'diagnostics';root.mkdir();crop=root/'crop.png';crop.write_bytes(b'local evidence')
    proof=dict(review_kind='INDEPENDENT_VISUAL',crop_image_sha256=file_digest(crop),receipt_sha256='1'*64)
    pin=fingerprint(proof);path=root/'bundle.json'
    path.write_text(json.dumps(dict(schema=bridge.ATTESTATIONS,entries=[dict(attestation=proof,attestation_sha256=pin,crop_file='crop.png')])))
    assert bridge.load_attestations(path,file_digest(path),tmp_path)==({pin:proof},file_digest(path))
    with pytest.raises(ValueError):bridge.load_attestations(path,None,tmp_path)
    with pytest.raises(ValueError):bridge.load_attestations(path,'0'*64,tmp_path)
    crop.write_bytes(b'tampered')
    with pytest.raises(ValueError):bridge.load_attestations(path,file_digest(path),tmp_path)
