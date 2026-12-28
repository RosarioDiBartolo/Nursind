from copy import deepcopy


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
    assert cli.main(['--workspace',str(tmp_path/'ws'),'--census','census.csv','--discover-scans','--until-complete','--limit','2'])==0
    assert len(calls)==2 and 'COMPLETE' in capsys.readouterr().out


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
