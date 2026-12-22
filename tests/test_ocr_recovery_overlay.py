import pytest
from core.events.extraction.ocr_recovery_overlay import apply_overlay, replacement
from core.pipeline.fingerprints import fingerprint
from core.semantic.ocr_gaps import ocr_issues


def test_approved_recovery_preserves_suffix_geometry_and_extract_payload():
    layout={'page_no':1,'words':[{'text':'E1943j','confidence':42,'word_index':0,'line_id':'l','x0':2,'y0':3,'x1':10,'y1':11}],
            'lines':[{'text':'E1943j','word_indices':[0],'line_id':'l'}]}
    original={'source':{'file_id':'f'},'extraction':{'source_sha256':'s'},'layout':{'pages':[layout]}}
    edit={'identity':{'file_id':'f','source_digest':'s','document':'docs/f.json','page_no':1,'layout_digest':fingerprint(layout)},
          'word_index':0,'bbox':[2,3,10,11],'kind':'visual_change','original':'E1943j','proposed':'E13:43','clock_confidence':96,'review_ref':'review#1'}
    result=apply_overlay(original,[edit],source_doc='docs/f.json')
    word=result['layout']['pages'][0]['words'][0]
    assert word['text']=='E1343j' and word['confidence']==96
    assert word['ocr_recovery']['original_text']=='E1943j' and word['ocr_recovery']['original_confidence']==42
    assert result['layout']['pages'][0]['lines'][0]['text']=='E1343j'
    assert original['layout']['pages'][0]['words'][0]['text']=='E1943j'
    assert result['extraction']==original['extraction']
    with pytest.raises(ValueError,match='Stale approved OCR layout'):
        apply_overlay(result,[edit])


def test_annotated_corroboration_leaves_text_and_raw_confidence():
    layout={'page_no':1,'words':[{'text':'U21:03j','confidence':40,'word_index':0,'line_id':'l','x0':2,'y0':3,'x1':10,'y1':11}],
            'lines':[{'text':'U21:03j','word_indices':[0],'line_id':'l'}]}
    p={'source':{'file_id':'f'},'extraction':{'source_sha256':'s'},'layout':{'pages':[layout]}}
    x={'identity':{'file_id':'f','source_digest':'s','document':'docs/f.json','page_no':1,'layout_digest':fingerprint(layout)},'word_index':0,'bbox':[2,3,10,11],'kind':'corroborated','original':'U21:03j','proposed':'U21:03','clock_confidence':91,'review_ref':'shadow'}
    amended=apply_overlay(p,[x])['layout']['pages'][0]
    assert amended['words'][0]['confidence']==40 and amended['words'][0]['text']=='U21:03j'
    assert not list(ocr_issues(amended,{}))
    x['proposed']='U21:04'
    with pytest.raises(ValueError,match='Corroboration changes clock'):
        apply_overlay(p,[x])


def test_column_and_direction_guards():
    assert replacement('17.33','13:33')=='13.33'
    with pytest.raises(ValueError,match='direction'):
        replacement('E0635','U06:35')
