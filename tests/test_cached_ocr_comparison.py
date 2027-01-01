import copy
import pytest

from core.documents.rapid_ocr import MODEL
from core.pipeline.fingerprints import fingerprint
from core.punch_coverage.benchmarks.cached_ocr_comparison import (
    ORIGINAL_MODEL, substitute_bound_model, validate_layout_receipt,
)


def test_model_id_preserved_through_original_substitute_guard():
    old = dict(document=dict(full_text='old'), extraction=dict(
        pages=[dict(page_no=1, method='normal')]), layout=dict(pages=[
            dict(page_no=1, width=100, height=100, words=[], lines=[dict(text='old')])]))
    fresh = dict(page_no=1, width=100, height=100, ocr_engine=ORIGINAL_MODEL,
                 words=[dict(confidence=.8, text='new')], lines=[dict(text='new')])
    original = copy.deepcopy(old)
    rewritten = substitute_bound_model(old, fresh, 1)
    assert old == original
    assert fingerprint(rewritten['layout']['pages'][0]) == fingerprint(fresh)
    assert rewritten['extraction']['pages'][0]['ocr_engine'] == ORIGINAL_MODEL
    with pytest.raises(ValueError, match='concrete_rapidocr_model_mismatch'):
        substitute_bound_model(old, dict(fresh, ocr_engine='rapidocr'), 1)
    with pytest.raises(ValueError, match='concrete_rapidocr_model_mismatch'):
        substitute_bound_model(old, dict(fresh, ocr_engine=MODEL), 1)
    with pytest.raises(ValueError, match='concrete_rapidocr_model_mismatch'):
        substitute_bound_model(old, dict(fresh, ocr_fallback=True), 1)


def test_original_receipt_requires_verified_rapidocr_profile():
    plan = dict(id='plan', producer=dict(settings={'lot': dict(options=dict(
        engine='rapidocr', fallback=False, gpu=False))}))
    row = dict(sample_id='sid', preflight='BOUND', binding={'source':'abc'}, lot='lot',
               source_digest='abc', page_no=1, layout_revision='xyz')
    layout = dict(plan_id='plan', sample_id='sid', binding=row['binding'],
                  layout=dict(page_no=1, ocr_engine=ORIGINAL_MODEL),
                  profile={'1':dict(status='success', page_no=1, document_id='sid',
                                    calls=[dict(engine='rapidocr')])})
    hold = dict(plan_id='plan',sample_id='sid',source_digest='abc',page_no=1,
                layout_revision='xyz',status='HOLD',phase='paired_parse',error_type='ValueError')
    validate_layout_receipt(plan, row, layout, hold)
    with pytest.raises(ValueError, match='original_layout_binding_mismatch'):
        validate_layout_receipt(plan, row, dict(layout,binding={}), hold)
    with pytest.raises(ValueError, match='original_hold_receipt_mismatch'):
        validate_layout_receipt(plan, row, layout, dict(hold,status='COMPLETE'))
    invalid = copy.deepcopy(layout)
    invalid['profile']['1']['calls'][0]['engine']='tesseract'
    with pytest.raises(ValueError, match='original_profile_engine_or_scope_mismatch'):
        validate_layout_receipt(plan, row, invalid, hold)
