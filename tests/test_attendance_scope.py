import pytest
from core.workspace.attendance_scope import classify_source


@pytest.mark.parametrize('text,meta,bound,expected',[
    ('Giugno 2024 E08:00 U14:00',{'method':'normal'},True,'UNCHANGED_USABLE_NATIVE_TEXT'),
    ('  \n',{'method':'ocr','ocr_reason':'no_usable_text'},True,'ELIGIBLE_NO_NATIVE_TEXT'),
    ('(cid:123) (cid:124)',{'method':'ocr','ocr_reason':'unmapped_pdf_glyphs'},True,'ELIGIBLE_CID_OCR_PROVENANCE'),
    ('(cid:123) (cid:124)',{'method':'ocr'},True,'HOLD_CID_PROVENANCE_REQUIRED'),
    (None,{},True,'HOLD_UNKNOWN_ORIGIN'),
    ('',{},False,'HOLD_UNKNOWN_ORIGIN'),
    ('Titolo nativo',{'method':'ocr','ocr_reason':'image_region_without_sufficient_text'},True,'HOLD_MIXED_ORIGIN'),
])
def test_source_scope_is_proven_not_inferred(text,meta,bound,expected):
    assert classify_source(text,meta,source_bound=bound)==expected
