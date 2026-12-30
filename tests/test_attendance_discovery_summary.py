import json
import logging
import sqlite3
import subprocess
import sys
import time

import pytest

from core.pipeline.progress import progress_operation
from core.workspace import attendance_discovery_summary as module
from core.workspace.canonical_page_state import POLICY
from core.workspace.global_parser_replay import packed


def fixture(tmp_path):
    workspace, journal = tmp_path/'workspace.sqlite', tmp_path/'journal.sqlite'
    identity = dict(revision=7,policy='frozen',census='census-digest')
    with sqlite3.connect(journal) as db:
        db.executescript('create table meta(key,value); create table groups(id,payload); create table pages(lot,ref,group_id); create table source_scope(lot,ref,sha,page,kind,status,reason);')
        db.executemany('insert into meta values(?,?)', [('identity',json.dumps(identity)),('source_scope_audit',json.dumps(dict(identity=identity)))])
        db.execute('insert into pages values(?,?,?)',('Blocco 1/test/artifacts','private-person-ref','g'))
        db.execute('insert into source_scope values(?,?,?,?,?,?,?)',('Blocco 1/test/artifacts','private-person-ref','a'*64,1,'scan','ELIGIBLE_SOURCE_CENSUS','no_native_text_scan'))
        db.execute('insert into groups values(?,?)',('g',packed(dict(publication='PROPOSAL_ONLY',coverage_complete_claimed=False,expectations=dict(
            holds=[dict(ref='private-person-ref',reason='period_unverified')],months=[dict(refs=['private-person-ref'],days=[dict(status='VERIFY_MISSING_DAY')])])))))
    journal.with_name('summary.json').write_text(json.dumps(dict(identity=identity,counts=dict(groups=1,pages=1,pending=0,failed=0))))
    row=dict(ref='private-person-ref',source_sha256='a'*64,page=1,page_state_policy=POLICY,page_state_stage='effective',
        page_state='REVIEW_REQUIRED',page_state_reason='coverage_unknown',coverage_basis='unknown',diagnostic_only=False,
        operational_queue_eligible=False,review_history_present=False,history_scope='unknown',delivery_counts={'review_pending':2},
        residual_gaps=[{'reason':'unresolved_period; missing_daily_row'},{'reason':'unresolved_period'}],
        gap_evidence=[{'type':'unresolved_event','status':'OPEN'},{'type':'unresolved_event','status':'RESOLVED'}])
    with sqlite3.connect(workspace) as db:
        db.executescript('create table metadata(key,value); create table explorer_projection(lot,ref,stage,payload); create table sources(lot,ref,id,kind,origin); create table detached_sources(lot,id,reason,payload); create table canonical_review_history(lot,ref,status,digest,page,reasons);')
        db.executemany('insert into metadata values(?,?)',[('revision','7'),('canonical_page_state',POLICY)])
        db.execute('insert into explorer_projection values(?,?,?,?)',('Blocco 1/test/artifacts',row['ref'],'effective',json.dumps(row)))
    return workspace,journal,tmp_path/'out'


def test_aggregate_reuses_only_diagnostics_and_canonical_flag(tmp_path,caplog):
    workspace,journal,output=fixture(tmp_path)
    before=(workspace.read_bytes(),journal.read_bytes())
    with caplog.at_level(logging.INFO):
        report,path=module.aggregate(workspace,journal,output,expected_revision=7,expected_policy='frozen')
    assert report['status']=='COMPLETE'
    assert report['counts']['operational_flag_false']==1 and report['candidates']==[]
    assert report['diagnostic_occurrences']['period_unverified']==1
    assert report['field_availability']['gap_counts']['unavailable_pages']==1
    assert report['field_availability']['delivery_counts']['items:review_pending']==2
    assert report['breakdown']['page_state_reason']=={'coverage_unknown':1}
    assert report['gap_types']['residual_gaps']['occurrences:unresolved_period']==2
    assert report['gap_types']['residual_gaps']['pages:unresolved_period']==1
    assert report['gap_types']['gap_evidence']['occurrences:unresolved_event:OPEN']==1
    assert report['gap_types']['gap_evidence']['occurrences:unresolved_event:RESOLVED']==1
    assert before==(workspace.read_bytes(),journal.read_bytes())
    assert 'private-person' not in path.read_text()+(output/'pages.jsonl').read_text()
    assert 'inizio' in caplog.text and 'fine | stato=success' in caplog.text


def test_snapshot_mismatch_and_unverified_canonical_are_closed(tmp_path):
    workspace,journal,output=fixture(tmp_path)
    with pytest.raises(ValueError,match='snapshot_mismatch'):
        module.aggregate(workspace,journal,output,expected_revision=8,expected_policy='frozen')
    assert not output.exists()
    with sqlite3.connect(workspace) as db:
        db.execute("update explorer_projection set payload=json_set(payload,'$.page_state_policy','old','$.operational_queue_eligible',1)")
    report,_=module.aggregate(workspace,journal,output,expected_revision=7,expected_policy='frozen')
    assert report['status']=='PARTIAL' and report['counts']['operational_flag_unknown']==1
    assert report['counts']['operational_flag_true']==0


def test_direct_and_archived_history_remain_protected(tmp_path):
    workspace,journal,output=fixture(tmp_path)
    with sqlite3.connect(workspace) as db:
        db.execute('insert into canonical_review_history values(?,?,?,?,?,?)',('Blocco 1/test/artifacts','private-person-ref','REVIEWED','a'*64,1,'[]'))
    report,_=module.aggregate(workspace,journal,output,expected_revision=7,expected_policy='frozen')
    assert report['counts']['protected']==1
    assert report['breakdown']['history_scope']=={'reviewed':1}


def test_stored_true_is_reported_but_review_conflict_never_admits(tmp_path):
    workspace,journal,output=fixture(tmp_path)
    with sqlite3.connect(workspace) as db:
        row=json.loads(db.execute('select payload from explorer_projection').fetchone()[0])
        row['operational_queue_eligible']=True
        db.execute('update explorer_projection set payload=?',(json.dumps(row),))
        db.execute('insert into sources values(?,?,?,?,?)',('Blocco 1/test/artifacts','private-person-ref','review-id','review','manual'))
    report,_=module.aggregate(workspace,journal,output,expected_revision=7,expected_policy='frozen')
    assert report['status']=='PARTIAL' and report['counts']['operational_flag_true']==1
    assert report['counts']['protected']==1 and report['candidates']==[]
    assert 'canonical_history_conflict' in (output/'pages.jsonl').read_text()


def test_pending_journal_or_shared_output_is_rejected(tmp_path):
    workspace,journal,output=fixture(tmp_path)
    with pytest.raises(ValueError,match='separate_output'):
        module.aggregate(workspace,journal,journal.parent,expected_revision=7,expected_policy='frozen')
    path=journal.with_name('summary.json')
    report=json.loads(path.read_text()); report['counts']['pending']=1; path.write_text(json.dumps(report))
    with pytest.raises(ValueError,match='incomplete_or_changed'):
        module.aggregate(workspace,journal,output,expected_revision=7,expected_policy='frozen')
    assert not output.exists()


def test_progress_during_stalled_read_and_cli_modes(tmp_path,monkeypatch,caplog):
    workspace,journal,output=fixture(tmp_path)
    original=module.unpack
    def stalled(value):
        time.sleep(.04)
        return original(value)
    monkeypatch.setattr(module,'unpack',stalled)
    monkeypatch.setattr(module,'progress_operation',lambda stage:progress_operation(stage,interval=.01))
    with caplog.at_level(logging.INFO):
        module.aggregate(workspace,journal,output,expected_revision=7,expected_policy='frozen')
    assert 'heartbeat' in caplog.text and 'nessun elemento completato' in caplog.text
    cmd=[sys.executable,'src/scripts/summarize_attendance_discovery.py','--workspace',str(workspace),'--journal',str(journal),
         '--output',str(output),'--revision','7','--policy','frozen']
    for mode in ([],['--verbose'],['--json']):
        result=subprocess.run(cmd+mode,capture_output=True,text=True,timeout=30)
        assert result.returncode==0 and 'Attendance aggregate' in result.stderr
        if mode==['--json']:
            assert json.loads(result.stdout)['counts']['pages']==1
        else:
            assert len(result.stdout.splitlines())==1 and '1 pagine' in result.stdout
    result=subprocess.run(cmd+['--revision','8','--json'],capture_output=True,text=True,timeout=30)
    assert result.returncode==1 and json.loads(result.stdout)['status']=='FAILED'
    with sqlite3.connect(workspace) as db:
        db.execute('delete from explorer_projection')
    result=subprocess.run(cmd,capture_output=True,text=True,timeout=30)
    assert result.returncode==2 and result.stdout.startswith('PARTIAL') and 'stato=partial' in result.stderr
