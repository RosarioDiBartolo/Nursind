"""Block Analyze dispatch is opt-in; legacy pipeline actions and proof inputs stay intact."""
import importlib.util
import json
from pathlib import Path
import sys

import pytest
from core.semantic import analysis_pipeline as ap


def loaded_script():
    path=Path(__file__).resolve().parents[1]/'src/scripts/run_pipeline.py'
    sys.path.insert(0,str(path.parents[0]))
    try:
        spec=importlib.util.spec_from_file_location('pipeline_analysis_cli_test',path)
        mod=importlib.util.module_from_spec(spec);spec.loader.exec_module(mod);return mod
    finally:sys.path.pop(0)


def test_explicit_block_dispatch_and_legacy_unchanged(monkeypatch,capsys):
    script=loaded_script();calls=[]
    monkeypatch.setattr(ap,'execute_block',lambda run,**kw:calls.append((run,kw)) or dict(block='Blocco 1',pages=15,status='DRY_RUN'))
    monkeypatch.setattr(script,'run_lots',lambda *a,**k:99)
    assert script.main(['--run','runs/Blocco 1','--steps','analyze_documents','--dry-run','--json'])==0
    assert calls[0][1]['dry_run'] is True and json.loads(capsys.readouterr().out)['status']=='DRY_RUN'
    assert script.main(['--run','runs/Blocco 1','--steps','parse_documents'])==99
    assert script.main(['--run','runs/Blocco 1','--steps','parse_documents','--analysis-max-regions','2'])==1
    assert script.main(['--run','runs/Blocco 1','--steps','extract_documents,analyze_documents'])==1
    assert script.main(['--run','runs/Blocco 1','--from','parse_documents','--through','analyze_documents'])==1
    assert script.main(['--run','runs/Blocco 1','--steps','analyze_documents','--lot','Bologna'])==1
    assert script.main(['--run','runs/Blocco 1','--steps','analyze_documents','--refresh'])==1
    assert len(calls)==1


def fake_inputs(monkeypatch,tmp_path,adapter_mode='GENERAL_RECEIPT_POLICY',job=None):
    monkeypatch.setattr(ap,'preflight',lambda run:dict(runs_root=tmp_path,workspace=tmp_path/'ws.sqlite',block='Blocco 1',pages=3,snapshot_revision=5))
    monkeypatch.setattr(ap,'job_status',lambda *a:job)
    calls=[]
    def analyze(*args,**kwargs):
        calls.append(('analyze',kwargs));return dict(job_id='job',status='COMPLETE_WITH_HOLD',pending=0,done=3)
    def recovery(*args,**kwargs):
        calls.append(('recovery',kwargs));return dict(status='COMPLETE',counts={'new_reads':1})
    monkeypatch.setattr(ap,'run_reanalysis',lambda *a,**kw:dict(status='COMPLETE',canonical_changes=0))
    monkeypatch.setattr(ap,'execute',analyze)
    monkeypatch.setattr(ap,'choose_adapter',lambda *a:(lambda:None,lambda:None,recovery,adapter_mode))
    return calls


def test_single_command_local_recovery_then_target_receipt_refresh(monkeypatch,tmp_path):
    calls=fake_inputs(monkeypatch,tmp_path)
    report=ap.execute_block(tmp_path,max_regions=3,recovery_seconds=33,recovery_pages=2)
    assert [x[0]for x in calls]==['analyze','recovery','analyze']
    assert calls[1][1]==dict(max_new=3,max_seconds=33,max_pages=2,execute=True)
    assert calls[2][1]['resume'] is True and calls[2][1]['max_pages']==6
    assert report['receipt_ingestion']=='REFRESHED_TARGET_PAGES_ONLY' and report['canonical_changes']==0


def test_partial_and_dry_run_never_start_ocr(monkeypatch,tmp_path):
    calls=fake_inputs(monkeypatch,tmp_path)
    assert ap.execute_block(tmp_path,dry_run=True)['status']=='DRY_RUN' and not calls
    monkeypatch.setattr(ap,'execute',lambda *a,**kw:dict(job_id='job',status='PAUSED_BUDGET',pending=2,done=1))
    assert ap.execute_block(tmp_path,max_pages=1)['recovery']['status']=='DEFERRED_UNTIL_ANALYSIS_COMPLETE' and not calls


def test_legacy_job_receipts_not_relabelled(monkeypatch,tmp_path):
    calls=fake_inputs(monkeypatch,tmp_path,adapter_mode='LEGACY_RECEIPT_POLICY',job=dict(job_id='old',summary_json='{}'))
    report=ap.execute_block(tmp_path)
    assert [x[0]for x in calls]==['analyze','recovery']
    assert calls[0][1]['resume'] and report['receipt_ingestion']=='SEPARATE_RECEIPTS_LEGACY_POLICY_NOT_MUTATED'
    with pytest.raises(ValueError,match='Nessuna analisi precedente'):
        monkeypatch.setattr(ap,'job_status',lambda *a:None);ap.execute_block(tmp_path,resume=True)


def test_exact_census_resume_discovery(tmp_path):
    from core.pipeline.fingerprints import file_digest
    path=tmp_path/'diagnostics/expected-punch-full-census-test/rev5/census.sqlite';path.parent.mkdir(parents=True);path.write_bytes(b'old sealed census')
    digest=file_digest(path);job=dict(summary_json=json.dumps({'census_sha256':digest}))
    assert ap.resolve_census(tmp_path,job,False,None,None)==(path,digest)
    path.write_bytes(b'changed')
    with pytest.raises(ValueError,match='census sigillato'):ap.resolve_census(tmp_path,job,False,None,None)


def test_reanalysis_bridge_automatic_for_legacy_and_budget_caps(monkeypatch,tmp_path):
    calls=fake_inputs(monkeypatch,tmp_path,adapter_mode='LEGACY_RECEIPT_POLICY',job=dict(job_id='old',summary_json='{}'))
    monkeypatch.setattr(ap,'run_reanalysis',lambda *a,**kw:calls.append(('reanalyze',kw)) or dict(status='COMPLETE',canonical_changes=0))
    report=ap.execute_block(tmp_path,max_regions=0)
    assert [x[0]for x in calls]==['analyze','reanalyze'] and report['reanalysis']['status']=='COMPLETE'
    with pytest.raises(ValueError,match='Budget'):ap.execute_block(tmp_path,max_regions=101)
    with pytest.raises(ValueError,match='Budget'):ap.execute_block(tmp_path,recovery_pages=401)


def test_new_scan_collect_analyze_cli_dispatch(monkeypatch,capsys):
    from core.semantic import analysis_sequence
    script=loaded_script();calls=[]
    monkeypatch.setattr(analysis_sequence,'sequence',lambda run,**kw:calls.append((run,kw)) or dict(block='Blocco 1',status='DRY_RUN',pages=20,lots=[]))
    assert script.main(['--run','runs/Blocco 1','--through','analyze_documents','--dry-run','--json'])==0
    assert json.loads(capsys.readouterr().out)['status']=='DRY_RUN' and calls[0][1]['dry_run']
    assert script.main(['--run','runs/Blocco 1','--steps','scan_documents,collect_pdfs,analyze_documents','--dry-run'])==0
    assert script.main(['--run','runs/Blocco 1','--through','analyze_documents','--refresh'])==1
    assert script.main(['--run','runs/Blocco 1','--steps','scan,collect_pdfs,analyze_documents','--lot','Bologna'])==1
    assert len(calls)==2
