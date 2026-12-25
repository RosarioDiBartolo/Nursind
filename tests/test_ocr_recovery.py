import json
from types import SimpleNamespace

import pymupdf
import pytest

from core.documents import ocr_recovery as recovery
from core.documents.ocr_recovery_policy import candidates, decision, explicit_clock
from core.documents.ocr_recovery_reader import source_box
from core.pipeline.fingerprints import file_digest


def word(text, confidence=42, index=0):
    return dict(text=text, confidence=confidence, word_index=index, x0=10, y0=10, x1=32, y1=18)


def reading(text, score=.98):
    return dict(text=text, score=score)


def test_recovery_prioritizes_invalid_even_at_high_confidence():
    layout = {'words': [word('E14:05'), word('U2401',99,1), word('08:15'), word('U24:00',99), word('E0655',99)]}
    result = candidates(layout)
    assert [(r['original'],r['reason']) for r in result] == [('U2401','invalid_clock'),('E14:05','low_confidence'),('08:15','low_confidence')]
    assert explicit_clock('U24:00')[3] and explicit_clock('E2500')[3] is False
    assert explicit_clock('E14433') is None


@pytest.mark.parametrize('original,reads,status', [
    ('E0685',['E06:55','E0655'],'suggested_invalid_repair'),
    ('E1943',['E13:43','E1343'],'review_changed_valid'),
    ('E0655',['E06:55','E0655'],'same_reading'),
    ('E0685',['E06:55','U0655'],'unresolved'),
    ('E0685',['E06:55','E06:56'],'unresolved'),
    ('E0685',['E06:55','E06:55!'],'unresolved'),
    ('E0685',['06:55','06:55'],'unresolved'),
])
def test_decision_never_selects_without_two_compatible_readings(original, reads, status):
    assert decision({'original':original}, [reading(r) for r in reads])['status']==status


def test_low_or_nonfinite_retry_scores_are_not_consensus():
    for score in [0.2,float('nan'),1.1]:
        assert decision({'original':'E0685'},[reading('E0655'),reading('E0655',score)])['status']=='unresolved'


@pytest.mark.parametrize('angle,size,bbox,expected', [
    (0,(100,200),(20,30,40,40),(18.5,28.5,41.5,41.5)),
    (90,(200,100),(20,30,40,40),(58.5,18.5,71.5,41.5)),
    (180,(100,200),(20,30,40,40),(58.5,158.5,81.5,171.5)),
    (270,(200,100),(20,30,40,40),(28.5,158.5,41.5,181.5)),
])
def test_crop_inverts_layout_rotation(angle,size,bbox,expected):
    page = SimpleNamespace(rect=pymupdf.Rect(0,0,100,200))
    clip, actual = source_box({'width':size[0],'height':size[1],'rotation_ccw':angle},page,bbox)
    assert tuple(clip)==pytest.approx(expected) and actual==angle


def test_geometry_mismatch_is_rejected():
    page = SimpleNamespace(rect=pymupdf.Rect(0,0,100,200))
    with pytest.raises(ValueError,match='incompatible_page_geometry'):
        source_box({'width':100,'height':100},page,[10,20,30,40])


def test_resume_preserves_extract_and_recomputes_changed_layout(tmp_path, monkeypatch):
    root = tmp_path/'artifacts'; directory=root/'documents'/'docs'; directory.mkdir(parents=True)
    pdf=tmp_path/'source.pdf'
    with pymupdf.open() as doc:
        doc.new_page(width=100,height=100);doc.save(pdf)
    digest=file_digest(pdf); document=directory/'test.json'
    payload={'source':{'file_id':'f'},'extraction':{'source_sha256':digest,'pages':[{'method':'ocr','page_no':1}]},
             'layout':{'pages':[{'page_no':1,'width':100,'height':100,'words':[word('E0685')]}]}}
    document.write_text(json.dumps(payload)); original=document.read_bytes()
    redirect={'source_sha256':digest,'doc_json':'docs/test.json','pdf':pdf}
    monkeypatch.setattr(recovery,'_receipts',lambda root:('lot',{'f':redirect},0,True))
    monkeypatch.setattr(recovery,'resolve_document',lambda *args:redirect)
    calls=[]
    def reader(*args):
        calls.append(True)
        return [reading('E0655'),reading('E06:55')]
    plan=recovery.plan_lot(root)
    assert plan['stats']['candidate_tokens']==1 and plan['stats']['candidate_pages']==1
    assert not (root/'ocr_recovery').exists() and not calls
    one=recovery.recover_lot(root,reader=reader)
    two=recovery.recover_lot(root,reader=reader)
    assert one['stats']['suggested_invalid_repair']==1 and two['stats']['reused_pages']==1
    assert len(calls)==1 and document.read_bytes()==original and file_digest(pdf)==digest
    # A corrupt page checkpoint must be rebuilt, not silently trusted.
    cached = root/'ocr_recovery'/one['page_checkpoints'][0]
    broken = json.loads(cached.read_text()); broken['results'][0]['proposed']='E00:00'
    cached.write_text(json.dumps(broken))
    rebuilt = recovery.recover_lot(root,reader=reader)
    assert rebuilt['stats']['new_pages']==1 and rebuilt['stats']['reused_cells']==1 and len(calls)==1
    filtered = recovery.recover_lot(root,reader=reader,reason='low_confidence')
    assert filtered['stats']['candidate_pages']==0 and len(calls)==1
    payload['layout']['pages'][0]['words'][0]['confidence']=43
    document.write_text(json.dumps(payload))
    three=recovery.recover_lot(root,reader=reader)
    assert three['stats']['new_pages']==1 and len(calls)==2
    assert one['page_checkpoints']!=three['page_checkpoints']


def test_pipeline_shadow_failure_does_not_stop_parse(tmp_path,monkeypatch):
    from core.semantic.pipeline import run
    from core.pipeline.checkpoint_modes import CHECKPOINT_ACTIONS
    config=SimpleNamespace(paths=SimpleNamespace(pipeline_root=tmp_path))
    calls=[]
    def extract(*args,**kwargs):
        calls.append('extract');return {'status':'ok','stats':{}}
    def parse(*args,**kwargs):
        calls.append('parse');return {'status':'ok','stats':{}}
    def recover(*args):
        calls.append('recover');raise RuntimeError('simulated OCR failure')
    monkeypatch.setitem(CHECKPOINT_ACTIONS,'extract_documents',extract)
    monkeypatch.setitem(CHECKPOINT_ACTIONS,'parse_documents',parse)
    monkeypatch.setattr(recovery,'recover_lot',recover)
    result=run(config,['extract_documents','parse_documents'],ocr_recovery=True)
    assert calls==['extract','recover','parse']
    assert result['outcomes'][0]['ocr_recovery']['status']=='warning'


def test_unpublished_extract_inventory_is_not_reported_complete(tmp_path,monkeypatch):
    monkeypatch.setattr(recovery,'_receipts',lambda root:('lot',{},0,False))
    result=recovery.recover_lot(tmp_path/'artifacts',reader=lambda *args:None)
    assert result['status']=='warning' and not result['extract_inventory_complete']



def test_candidates_relevant_malformed_and_generic_tokens_with_exclusion():
    layout={'words':[word('|el955',46.8,1), word('|EO801',80,2), word('Totale',44,3),
                     word('2026',37,4), word('normal',99,5), word('unknown',None,6),
                     {**word('broken',33,7),'x1':10}, word('low',float('nan'),8)]}
    result=candidates(layout, exclude_word_indices={2})
    assert [(r['word_index'], r['reason'], r['candidate_scope']) for r in result] == [
        (1,'ambiguous_clock','ambiguous_explicit_clock'), (4,'low_confidence','temporal_or_numeric_token'),
        (3,'low_confidence','other_text')]
    assert result[0]['original']=='|el955' and result[0]['bbox']==[10,10,32,18]
    assert candidates(layout)[1]['word_index']==2


@pytest.mark.parametrize('original,reads,status', [
    ('|el955',['E1955','E19:55'],'suggested_ambiguous_repair'),
    ('|EO801',['E0801','U08:01'],'unresolved'),
    ('|el955',['E19:55','E19:56'],'unresolved'),
    ('Totale',['Totale','Totale'],'same_reading'),
    ('202G',['2026','2026'],'review_changed_text'),
    ('08:15',['08:16','08:16'],'review_changed_valid'),
    ('bad',['E19:55','E1955'],'unresolved'),
])
def test_expanded_decisions_are_non_mutating(original, reads, status):
    candidate={'original':original}
    assert decision(candidate,[reading(x) for x in reads])['status']==status
    assert candidate=={'original':original}



def test_larger_budgets_and_reason_changes_reuse_independent_token_checkpoint(tmp_path, monkeypatch):
    root=tmp_path/'artifacts'; directory=root/'documents'/'docs'; directory.mkdir(parents=True)
    pdf=tmp_path/'source.pdf'
    with pymupdf.open() as doc:
        doc.new_page(width=100,height=100);doc.save(pdf)
    digest=file_digest(pdf)
    payload={'source':{'file_id':'f'},'extraction':{'source_sha256':digest,'pages':[{'method':'ocr','page_no':1}]},
             'layout':{'pages':[{'page_no':1,'width':100,'height':100,'words':[
                 word('E0685',42,1), word('|el955',44,2), word('Totale',40,3)]}]}}
    (directory/'test.json').write_text(json.dumps(payload))
    redirect={'source_sha256':digest,'doc_json':'docs/test.json','pdf':pdf}
    monkeypatch.setattr(recovery,'_receipts',lambda root:('lot',{'f':redirect},0,True))
    monkeypatch.setattr(recovery,'resolve_document',lambda *args:redirect)
    calls=[]
    def reader(*args):
        calls.append(True)
        return [reading('E0655'),reading('E06:55')]
    first=recovery.recover_lot(root,max_cells=1,reader=reader)
    second=recovery.recover_lot(root,max_cells=3,reader=reader)
    filtered=recovery.recover_lot(root,max_cells=2,reason='ambiguous_clock',reader=reader)
    assert first['stats']['deferred_cells']==2 and first['stats']['new_cells']==1
    assert second['stats']['deferred_cells']==0 and second['stats']['reused_cells']==1
    assert second['stats']['new_cells']==2 and filtered['stats']['new_cells']==0
    assert filtered['stats']['reused_cells']==1 and len(calls)==3
