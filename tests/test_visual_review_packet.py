import json
from io import BytesIO
from pathlib import Path

import pytest
from PIL import Image

from core.integration.visual_review_packet import prepare_view, project
from core.integration.visual_inventory import validate
from core.tools.review_campaign_exclusion import ReviewHistory


ROOT = Path(__file__).resolve().parents[1] / 'docs/ai-review'
SCHEMA = ROOT / 'trascrizione.schema.json'
RAW = (ROOT / 'esempio.json').read_bytes()
EXPECTED = json.loads((ROOT / 'esempio.observations.json').read_bytes())
PAGE = EXPECTED['pages'][0]
A = {k: PAGE[k] for k in ('page_ref','source_digest','revision')}
A.update(lot='A', original_page=1)
B = dict(A, lot='B', revision='second')
VIEW = dict(page_id='demo-01', allowed=[(20,0,100,100)],
            required=[(25,0,100,10),(28,15,99,93)],prohibited=[(0,0,20,100)])


def synthetic():
    im = Image.new('RGB',(100,100),'black')
    im.info['personal'] = 'SYNTHETIC'
    return im


def test_mask_legend_and_v2_reference():
    receipt, raw = prepare_view(ReviewHistory(complete=True),[A,B],source=synthetic,**VIEW)
    image = Image.open(BytesIO(raw))
    assert image.getpixel((19,0)) == (255,255,255) and image.getpixel((25,2)) == (0,0,0)
    assert 'personal' not in image.info
    args = dict(schema=SCHEMA, receipt=receipt, artifact='esempio.json',source=EXPECTED['source'])
    first, alias = project(RAW,assignments=[A,B], **args)
    assert first == EXPECTED
    assert alias['pages'][0]['revision']=='second'
    with pytest.raises(ValueError,match='stale_assignment'):
        project(RAW,assignments=[A], **args)


def test_mixed_or_unknown_scope_rejects_before_rendering():
    history = ReviewHistory()
    for _ in range(2):
        with pytest.raises(ValueError):
            prepare_view(history,[A,B],source=lambda:pytest.fail('rendered'),**VIEW)
        history.record(B,'existing')
        history.complete = True


@pytest.mark.parametrize('bad', [dict(required=[(15,0,50,5)]),
                                 dict(prohibited=[(19,5,21,6)]),dict(prohibited=[])])
def test_mask_must_preserve_evidence_and_hide_identifiers(bad):
    with pytest.raises(ValueError):
        prepare_view(ReviewHistory(complete=True),[A],source=synthetic,**{**VIEW,**bad})


@pytest.mark.parametrize('field,value', [('id','r1'),('day',12),('weekday','Gio'),
                                         ('date','2022-02-31'),('period_id','other')])
def test_bad_row_identity(field,value):
    data = json.loads(RAW)
    data['tables'][0]['rows'][1][field] = value
    with pytest.raises(ValueError):
        validate(json.dumps(data),page_id='demo-01',schema=SCHEMA)


@pytest.mark.parametrize('field,value', [('direction','U'),('time','07:29'),
    ('time','24:01'),('literal','07.30*'),('bbox',[0,0,1,1]),('bbox',[.4,.4,.3,.3])])
def test_no_guessing_values_or_positions(field,value):
    data = json.loads(RAW)
    data['tables'][0]['rows'][0]['cells'][0]['events'][0][field] = value
    with pytest.raises(ValueError):
        validate(json.dumps(data),page_id='demo-01',schema=SCHEMA)


def test_incomplete_table_duplicate_key_and_false_ok_rejected():
    data = json.loads(RAW)
    data['tables'][0]['rows'][0]['cells'].pop()
    for raw in [json.dumps(data),RAW.replace(b'"partial"',b'"ok"'),
                RAW.replace(b'"page_id":',b'"page_id": "wrong", "page_id":')]:
        with pytest.raises(ValueError):
            validate(raw,page_id='demo-01',schema=SCHEMA)
