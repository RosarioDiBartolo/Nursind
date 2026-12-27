import json
from pathlib import Path
from unittest.mock import Mock
import pytest
from core.workspace import orientation_recovery as r
from core.workspace.orientation_binding import literal_proposal


def test_literal_exact_direction():
    task={'direction':None,'printed_date':'2024-01-02'}
    def read(a,b):
        return [{'variant':'raw','text':a,'score':.99},{'variant':'contrast','text':b,'score':.99}]
    assert literal_proposal(task,read('E19:55','E19:55'))['suggested_event']['direction']=='E'
    assert literal_proposal(task,read('E19:55','U19:55'))['suggested_event'] is None
    assert literal_proposal(task,read('19:55','19:55'))['suggested_event'] is None


def test_resume_preserves_exact_checkpoint(tmp_path,monkeypatch):
    page={'value':1}
    i={'lot':'l','ref':'r','effective_sha256':r.fingerprint(page)}
    region={'task':{'task_id':'abc','identity':i},'predecessor':{'id':1}}
    plan=r.seal(dict(schema=r.SCHEMA,policy=r.policy(),records=[region],workspace_revision=1,holds=[]))
    db=Mock()
    monkeypatch.setattr(r,'read_db',lambda _:db)
    monkeypatch.setattr(r,'snapshot_revision',lambda _:1)
    monkeypatch.setattr(r,'page_from',lambda *args:page)
    monkeypatch.setattr(r,'predecessor',lambda *args:region['predecessor'])
    read=Mock(return_value=r.seal(dict(region=region,policy=r.policy(),result={'suggested_event':None})))
    monkeypatch.setattr(r,'one',read)
    assert r.execute(Path('unused'),plan,tmp_path,reader=object())['counts']['new_reads']==1
    assert r.execute(Path('unused'),plan,tmp_path,reader=object())['counts']['reused_checkpoint']==1
    assert read.call_count==1
    cp=tmp_path/'regions/abc.json'
    data=json.loads(cp.read_bytes());data['region']['predecessor']['id']=2
    cp.write_text(json.dumps(data))
    with pytest.raises(ValueError):r.execute(Path('unused'),plan,tmp_path,reader=object())
