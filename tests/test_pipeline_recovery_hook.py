"""D12.1: recovery hook is shared by verified Extract outcomes, never by failures."""
import json
from pathlib import Path
from types import SimpleNamespace

import pymupdf
import pytest
from core.documents import ocr_recovery
from core.pipeline.checkpoint_modes import CHECKPOINT_ACTIONS
from core.pipeline.fingerprints import file_digest
from core.semantic import resume
from core.semantic.pipeline import run


def config(root):
    return SimpleNamespace(paths=SimpleNamespace(pipeline_root=root))


@pytest.mark.parametrize('action', ['run', 'reuse'])
@pytest.mark.parametrize('enabled', [False, True])
@pytest.mark.parametrize('shadow_status', ['ok', 'warning', 'exception'])
def test_exactly_one_shadow_hook_only_after_verified_extract(tmp_path, monkeypatch, action, enabled, shadow_status):
    calls = []
    monkeypatch.setattr(resume, 'decision', lambda cfg, step, mode: (action if step == 'extract_documents' else 'run', 'verified'))
    def extract(*args, **kwargs):
        calls.append('extract')
        return {'status': 'ok', 'stats': {'pages_reused': 1}}
    def parse(*args, **kwargs):
        calls.append('parse')
        return {'status': 'ok'}
    def recover(root):
        assert root == tmp_path
        calls.append('recover')
        if shadow_status == 'exception':
            raise RuntimeError('private exception detail')
        return {'status': shadow_status, 'report': 'shadow.json', 'stats': {'reused_cells': 1}}
    monkeypatch.setitem(CHECKPOINT_ACTIONS, 'extract_documents', extract)
    monkeypatch.setitem(CHECKPOINT_ACTIONS, 'parse_documents', parse)
    monkeypatch.setattr(ocr_recovery, 'recover_lot', recover)
    result = run(config(tmp_path), ['extract_documents', 'parse_documents'], ocr_recovery=enabled)
    assert calls == (['extract'] if action == 'run' else []) + (['recover'] if enabled else []) + ['parse']
    first = result['outcomes'][0]
    assert first['action'] == action
    if not enabled:
        assert 'ocr_recovery' not in first
    elif shadow_status == 'exception':
        assert first['ocr_recovery'] == {'status': 'warning', 'error': 'RuntimeError'}
    else:
        assert first['ocr_recovery'] == {'status': shadow_status, 'report': 'shadow.json', 'stats': {'reused_cells': 1}}
    assert result['outcomes'][-1]['status'] == 'ok'


@pytest.mark.parametrize('status', ['warning', 'interrupted', 'invalid'])
def test_unverified_extract_never_recovers_or_parses(tmp_path, monkeypatch, status):
    monkeypatch.setitem(CHECKPOINT_ACTIONS, 'extract_documents', lambda *args, **kwargs: {'status': status})
    monkeypatch.setitem(CHECKPOINT_ACTIONS, 'parse_documents', lambda *args, **kwargs: pytest.fail('unexpected parse'))
    monkeypatch.setattr(ocr_recovery, 'recover_lot', lambda *args, **kwargs: pytest.fail('unexpected recovery'))
    if status == 'invalid':
        with pytest.raises(ValueError, match='explicit status'):
            run(config(tmp_path), ['extract_documents', 'parse_documents'], ocr_recovery=True)
    else:
        result = run(config(tmp_path), ['extract_documents', 'parse_documents'], ocr_recovery=True)
        assert result['outcomes'] == [{'step': 'extract_documents', 'action': 'run', 'reason': 'checkpoint coordinator: resume', 'status': status, 'stats': {}}]


def test_reuse_then_resume_real_recovery_checkpoint_is_shadow_only(tmp_path, monkeypatch):
    root = tmp_path / 'artifacts'
    doc = root / 'documents/docs/card.json'
    doc.parent.mkdir(parents=True)
    pdf = tmp_path / 'source.pdf'
    with pymupdf.open() as p:
        p.new_page(width=100, height=100)
        p.save(pdf)
    sha = file_digest(pdf)
    words = [dict(word_index=0, text='E0685', confidence=40, x0=10, y0=10, x1=32, y1=18)]
    doc.write_text(json.dumps({'source': {'file_id': 'f'}, 'extraction': {'source_sha256': sha, 'pages': [{'method': 'ocr', 'page_no': 1}]}, 'layout': {'pages': [{'page_no': 1, 'width': 100, 'height': 100, 'words': words}]}}))
    before_doc = doc.read_bytes()
    receipt = {'source_sha256': sha, 'doc_json': 'docs/card.json', 'pdf': pdf}
    monkeypatch.setattr(ocr_recovery, '_receipts', lambda p: ('lot', {'f': receipt}, 0, True))
    monkeypatch.setattr(ocr_recovery, 'resolve_document', lambda *args: receipt)
    calls = []
    def reader(*args):
        calls.append(True)
        return [{'text': 'E0655', 'score': .98}, {'text': 'E06:55', 'score': .98}]
    monkeypatch.setattr(ocr_recovery, 'CellReader', lambda: reader)
    # Test the actual checkpoint action branch (internally reused extract) then verified outer reuse.
    monkeypatch.setitem(CHECKPOINT_ACTIONS, 'extract_documents', lambda *args, **kwargs: {'status': 'ok', 'stats': {'pages_reused': 1}})
    first = run(config(root), ['extract_documents'], ocr_recovery=True)
    monkeypatch.setattr(resume, 'decision', lambda *args, **kwargs: ('reuse', 'verified'))
    second = run(config(root), ['extract_documents'], ocr_recovery=True, resume=True)
    assert first['outcomes'][0]['ocr_recovery']['stats']['new_cells'] == 1
    assert second['outcomes'][0]['ocr_recovery']['stats']['reused_cells'] == 1
    assert len(calls) == 1
    assert doc.read_bytes() == before_doc and file_digest(pdf) == sha
    assert not (root / 'ocr_recovery/approved.json').exists()
    assert not (root / 'parsed').exists() and not (root / 'effective').exists()
    assert {p.name for p in root.iterdir()} == {'documents', 'ocr_recovery'}


def test_cli_flag_and_dry_run(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / 'src/scripts'))
    from scripts import run_pipeline
    seen = []
    def run_lots(args, execute, **kwargs):
        seen.append(execute(config(tmp_path), False))
        return 0
    def run_stage(*args, **kwargs):
        return {'enabled': kwargs['ocr_recovery']}
    monkeypatch.setattr(run_pipeline, 'run_lots', run_lots)
    monkeypatch.setattr(run_pipeline, 'run', run_stage)
    args = ['--run', str(tmp_path), '--steps', 'extract_documents']
    assert run_pipeline.main(args) == 0
    assert seen[-1] == {'enabled': False}
    assert run_pipeline.main(args + ['--ocr-recovery']) == 0
    assert seen[-1] == {'enabled': True}
    assert run_pipeline.main(args + ['--ocr-recovery', '--dry-run']) == 0
    assert seen[-1]['planned'] and seen[-1]['ocr_recovery'] == 'shadow'
    assert not list(tmp_path.iterdir())
    assert run_pipeline.main(['--run', str(tmp_path), '--steps', 'parse_documents', '--ocr-recovery']) == 1
