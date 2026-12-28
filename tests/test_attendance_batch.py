from copy import deepcopy
import json

import pytest


def test_batch_resumes_passes_and_stops_when_pending_is_zero(monkeypatch,tmp_path,capsys):
    monkeypatch.syspath_prepend('src/scripts')
    import preview_attendance as cli
    calls=[]
    def discover(*args,**kwargs):
        calls.append(kwargs)
        return dict(identity={'revision':7},counts=dict(status='PARTIAL' if len(calls)==1 else 'COMPLETE',
            pages=3,processed=2 if len(calls)==1 else 1,reused=0 if len(calls)==1 else 2,
            pending=1 if len(calls)==1 else 0,failed=0,held_pages=0)),tmp_path/'summary.json'
    monkeypatch.setattr(cli,'discover',discover)
    monkeypatch.setattr(cli,'audit_scope',lambda *a:(dict(identity={'revision':7},status='COMPLETE',counts={}),tmp_path/'scope.json'))
    assert cli.main(['--workspace',str(tmp_path/'ws'),'--census','census.csv','--discover-scans','--until-complete','--limit','2'])==0
    assert len(calls)==2 and 'COMPLETE' in capsys.readouterr().out


@pytest.mark.parametrize('mode',[[],['--verbose'],['--json']])
def test_finished_batch_does_not_claim_blank_pages_complete(monkeypatch,tmp_path,capsys,mode):
    monkeypatch.syspath_prepend('src/scripts')
    import preview_attendance as cli
    monkeypatch.setattr(cli,'discover',lambda *a,**k:(dict(identity={'revision':7},counts=dict(status='COMPLETE',
        pages=1,processed=0,reused=1,pending=0,failed=0,held_pages=0)),tmp_path/'summary.json'))
    monkeypatch.setattr(cli,'audit_scope',lambda *a:(dict(identity={'revision':7},status='PARTIAL',counts={'held':1}),tmp_path/'scope.json'))
    assert cli.main(['--workspace',str(tmp_path/'ws'),'--census','census.csv','--discover-scans','--until-complete']+mode)==2
    output=capsys.readouterr().out
    if mode==['--json']:
        assert json.loads(output)['status']=='PARTIAL'
    else:
        assert '1 HOLD' in output and len(output.splitlines())==1


def test_batch_rejects_changed_snapshot(monkeypatch,tmp_path):
    monkeypatch.syspath_prepend('src/scripts')
    import preview_attendance as cli
    result=dict(identity={'revision':7},counts=dict(status='PARTIAL',pages=3,processed=1,reused=0,pending=1,failed=0,held_pages=0))
    calls=[]
    def discover(*args,**kwargs):
        calls.append(1)
        value=deepcopy(result)
        value['identity']['revision']=6+len(calls)
        return value,tmp_path/'summary.json'
    monkeypatch.setattr(cli,'discover',discover)
    assert cli.main(['--workspace',str(tmp_path/'ws'),'--census','census.csv','--discover-scans','--until-complete'])==1
    assert len(calls)==2


@pytest.mark.parametrize('mode',[[],['--verbose'],['--json']])
def test_medium_command_refreshes_expectations_and_preserves_partial_admission(monkeypatch,tmp_path,capsys,mode):
    monkeypatch.syspath_prepend('src/scripts')
    import preview_attendance as cli
    steps=[]
    def medium(*a,**k):
        steps.append('medium')
        return dict(revision=7,status='COMPLETE',processed=1,reused=0,held=0,pending=0),tmp_path/'queue.json'
    def scans(*a,**k):
        steps.append('expectations')
        return dict(identity={'revision':7},status='PARTIAL'),tmp_path/'batch-summary.json'
    monkeypatch.setattr(cli,'run_pass',medium)
    monkeypatch.setattr(cli,'index_existing',lambda *a,**k:steps.append('index'))
    monkeypatch.setattr(cli,'scan_batch',scans)
    assert cli.main(['--workspace',str(tmp_path/'ws'),'--discover-medium','--medium-archive','archive',
                     '--census','census.csv']+mode)==2
    assert steps==['medium','index','expectations']
    persisted=json.loads((tmp_path/'queue.json').read_bytes())
    assert persisted['expectations_status']=='PARTIAL'
    output=capsys.readouterr().out
    assert json.loads(output)['status']=='PARTIAL' if mode==['--json'] else len(output.splitlines())==1
