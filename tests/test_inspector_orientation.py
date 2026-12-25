import json

import fitz
import numpy as np
import pytest

from conftest import detached_fixture_catalog
from core.pipeline.fingerprints import file_digest
from core.tools.inspector_thumbnail import ThumbnailCache, extraction_rotation


def asymmetric_pdf(path, metadata_rotation=0):
    with fitz.open() as pdf:
        page=pdf.new_page(width=200,height=400)
        page.draw_rect(fitz.Rect(10,20,60,90),color=None,fill=(1,0,0))
        page.draw_rect(fitz.Rect(115,300,185,360),color=None,fill=(0,0,1))
        page.set_rotation(metadata_rotation)
        pdf.save(path)


def pixels(data):
    pix=fitz.Pixmap(data)
    return np.frombuffer(pix.samples,dtype=np.uint8).reshape((pix.height,pix.width,pix.n))


@pytest.mark.parametrize('angle',[0,90,180,270])
@pytest.mark.parametrize('metadata',[0,90])
def test_cached_thumbnail_orientation_applies_exact_extra_rotation(tmp_path,angle,metadata):
    path=tmp_path/'asymmetric.pdf'
    asymmetric_pdf(path,metadata)
    sha=file_digest(path)
    payload={'extraction':{'source_sha256':sha},
             'layout':{'pages':[{'page_no':1,'rotation_ccw':angle}]}}
    cache=ThumbnailCache(tmp_path/'cache')
    # Low-resolution grid and high-resolution lens use the identical angle.
    for width in (160,640,2048):
        original=cache.get(payload,path,None,1,width,'original')
        actual=cache.get(payload,path,None,1,width)
        assert np.array_equal(pixels(actual),np.rot90(pixels(original),angle//90))
        assert actual==cache.get(payload,path,None,1,width,'ocr')
        assert len(list(cache.root.glob('*.png'))) == (1 if angle==0 else 2)*(1+(160,640,2048).index(width))
    assert file_digest(path)==sha


def test_thumbnail_unknown_does_not_invent_orientation():
    assert extraction_rotation({},1) is None
    assert extraction_rotation({'layout':{'pages':None}},1) is None
    assert extraction_rotation({'layout':{'pages':[{'page_no':1}]}},1)==0
    assert extraction_rotation({'layout':{'pages':[{'page_no':1,'rotation_ccw':45}]}},1) is None
    assert extraction_rotation({'layout':{'pages':[{'page_no':1},{'page_no':1}]}},1) is None


def test_thumbnail_api_orientation_header_and_selection(tmp_path):
    from api.server import create_app
    from api.security import SecuritySettings
    from fastapi.testclient import TestClient

    folder=tmp_path/'lot'/'documents'/'docs'
    folder.mkdir(parents=True)
    source=tmp_path/'card.pdf'
    asymmetric_pdf(source,90)
    sha=file_digest(source)
    payload={'source':{'local':True,'drive_path':str(source)},
             'document':{'page_count':1},'extraction':{'source_sha256':sha},
             'layout':{'pages':[{'page_no':1,'width':200,'height':400,'rotation_ccw':90}]}}
    (folder/'card.json').write_text(json.dumps(payload),encoding='utf-8')
    origin='https://explorer.example.org'
    security=SecuritySettings((origin,), 'https://team.cloudflareaccess.com','aud')
    with TestClient(create_app(tmp_path,tmp_path/'state',security,catalog=detached_fixture_catalog(tmp_path),
                    verifier=lambda token: token=='valid')) as client:
        params=dict(lot='lot',doc='card.json',page=1,width=320)
        headers={'Origin':origin,'cf-access-jwt-assertion':'valid'}
        actual=client.get('/api/thumbnail',params=params,headers=headers)
        original=client.get('/api/thumbnail',params=dict(params,orientation='original'),headers=headers)
        assert actual.status_code==original.status_code==200
        assert actual.headers['X-OCR-Rotation-CCW']==original.headers['X-OCR-Rotation-CCW']=='90'
        assert 'X-OCR-Rotation-CCW' in actual.headers['Access-Control-Expose-Headers']
        assert np.array_equal(pixels(actual.content),np.rot90(pixels(original.content)))
        assert client.get('/api/thumbnail',params=dict(params,orientation='bad'),headers=headers).status_code==400
        assert client.get('/api/thumbnail',params=dict(params,page=2),headers=headers).status_code==404
    assert file_digest(source)==sha
