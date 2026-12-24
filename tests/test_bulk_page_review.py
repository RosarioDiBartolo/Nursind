from conftest import detached_fixture_catalog
import fitz
import pytest

from core.tools.inspector_thumbnail import ThumbnailCache, SourcePDFError
from core.workspace.store import Workspace
from test_manual_period import setup


def test_bulk_equivalent_to_individual_and_rejects_stale(tmp_path):
    root=tmp_path/'lot'
    original,_=setup(root,pages=2)
    refs=[p['page_ref'] for p in original['pages']]
    a=Workspace(tmp_path/'a.sqlite')
    b=Workspace(tmp_path/'b.sqlite')
    for ws in (a,b):
        ws.import_lot('lot',root)
    revision=a.status('lot')['revision']
    result=a.set_page_states('lot',refs+['unknown'],'EMPTY_VALID',expected=revision)
    assert [r['accepted'] for r in result['results']]==[True,True,False]
    for ref in refs:
        b.set_page_state('lot',ref,'EMPTY_VALID')
    assert a.compose('lot')['documents']==b.compose('lot')['documents']
    assert a.sources('lot')==b.sources('lot')
    with pytest.raises(ValueError,match='Workspace changed'):
        a.set_page_states('lot',refs,'AUTO',expected=revision)
    before=a.sources('lot')
    result=a.set_page_states('lot',refs,'COMPLETE',expected=result['revision'])
    assert all(not r['accepted'] for r in result['results'])
    assert a.sources('lot')==before
    a.set_page_states('lot',refs,'AUTO',expected=result['revision'])
    assert all(not a.page('lot',ref)['page']['quality'].get('manual_classification') for ref in refs)


def test_thumbnail_cache_is_content_bound(tmp_path):
    from core.pipeline.fingerprints import file_digest
    source=tmp_path/'doc.pdf'
    with fitz.open() as pdf:
        pdf.new_page(width=200,height=400)
        pdf.new_page(width=400,height=200)
        pdf.save(source)
    payload={'extraction':{'source_sha256':file_digest(source)}}
    cache=ThumbnailCache(tmp_path/'cache')
    first=cache.get(payload,source,None,1,160)
    assert first.startswith(b'\x89PNG')
    assert first==cache.get(payload,source,None,1,160)
    assert cache.get(payload,source,None,2,160)!=first
    assert len(list(cache.root.glob('*.png')))==2
    for size in (640,800,2048):
        image=cache.get(payload,source,None,1,size)
        pix=fitz.Pixmap(image)
        assert max(pix.width,pix.height)==size
        assert image==cache.get(payload,source,None,1,size)
    assert len(list(cache.root.glob('*.png')))==5
    with pytest.raises(SourcePDFError):
        cache.get(payload,source,None,3,160)
    with pytest.raises(SourcePDFError):
        cache.get({'extraction':{'source_sha256':'invalid'}},source,None,1,160)


def test_thumbnail_route_requires_auth_and_never_uses_public_cache(tmp_path):
    import json
    from core.pipeline.fingerprints import file_digest
    from fastapi.testclient import TestClient
    from api.server import create_app
    from api.security import SecuritySettings

    folder=tmp_path/'lot'/'documents'/'docs'
    folder.mkdir(parents=True)
    source=tmp_path/'card.pdf'
    with fitz.open() as pdf:
        pdf.new_page(width=200,height=400)
        pdf.save(source)
    payload={'source':{'local':True,'drive_path':str(source)},
             'document':{'page_count':1},
             'extraction':{'source_sha256':file_digest(source)}}
    (folder/'card.json').write_text(json.dumps(payload),encoding='utf-8')
    origin='https://explorer.example.org'
    security=SecuritySettings((origin,), 'https://team.cloudflareaccess.com','aud')
    with TestClient(create_app(tmp_path,tmp_path/'state',security,catalog=detached_fixture_catalog(tmp_path),
                    verifier=lambda token: token=='valid')) as client:
        params=dict(lot='lot',doc='card.json',page=1,width=320)
        assert client.get('/api/thumbnail',params=params).status_code==401
        assert client.post('/api/workspace/page-state/bulk',json={}).status_code==401
        headers={'Origin':origin,'cf-access-jwt-assertion':'valid'}
        response=client.get('/api/thumbnail',params=params,headers=headers)
        assert response.status_code==200,response.text[:100]
        assert response.headers['content-type']=='image/png'
        assert 'no-store' in response.headers['cache-control']
        assert response.content.startswith(b'\x89PNG')
        assert client.get('/api/thumbnail',params=dict(params,width=5000),headers=headers).status_code==400
        assert client.get('/api/thumbnail',params=dict(params,page=2),headers=headers).status_code==404


def test_bulk_api_updates_delivery_queue_and_filters(tmp_path):
    from api.server import create_app
    from api.security import SecuritySettings
    from fastapi.testclient import TestClient
    root=tmp_path/'Block'/'lot'
    original,_=setup(root,pages=2)
    lot='Block/lot'
    refs=[p['page_ref'] for p in original['pages']]
    ws=Workspace(tmp_path/'.workspace.sqlite')
    ws.import_lot(lot,root)
    revision=ws.status(lot)['revision']
    with TestClient(create_app(tmp_path,tmp_path/'state',SecuritySettings()),base_url='http://localhost') as client:
        payload=dict(lot=lot,refs=refs,state='EMPTY_VALID',revision=revision)
        response=client.post('/api/workspace/page-state/bulk',json=payload)
        assert response.status_code==201,response.text
        assert all(r['accepted'] for r in response.json()['results'])
        assert client.post('/api/workspace/page-state/bulk',json=payload).status_code==409
        query=dict(lot=lot,stage='effective',source='review',view='to-review',min=1)
        assert client.get('/api/explorer',params=query).json()['total']==0
        query=dict(lot=lot,stage='effective',source='all',view='pages',classification='EMPTY_VALID',state='EMPTY_VALID')
        assert client.get('/api/explorer',params=query).json()['total']==2


def test_remote_thumbnail_uses_verified_pdf_and_reports_missing_configuration(tmp_path, monkeypatch):
    from core.tools import inspector_pdf
    from core.errors import ConfigurationError
    from hashlib import sha256
    with fitz.open() as pdf:
        pdf.new_page(width=200,height=400)
        data=pdf.tobytes()
    payload={'source':{'file_id':'synthetic-drive-id'},'extraction':{'source_sha256':sha256(data).hexdigest()}}
    remote=inspector_pdf.RemotePDFCache(tmp_path/'pdf')
    thumbs=ThumbnailCache(tmp_path/'thumb')
    def missing():
        raise ConfigurationError('not configured')
    monkeypatch.setattr(inspector_pdf,'load_creds',missing)
    with pytest.raises(SourcePDFError,match='drive_configuration_missing'):
        thumbs.get(payload,None,remote,1,320)
    calls=[]
    monkeypatch.setattr(inspector_pdf,'load_creds',lambda: object())
    monkeypatch.setattr(inspector_pdf,'get_drive_service',lambda creds: object())
    def download(*args,**kwargs):
        calls.append(kwargs['file_id'])
        return {'status':'success','data':data}
    monkeypatch.setattr(inspector_pdf,'download_pdf_bytes_for_index_item',download)
    assert thumbs.get(payload,None,remote,1,320).startswith(b'\x89PNG')
    assert thumbs.get(payload,None,remote,1,640).startswith(b'\x89PNG')
    assert calls==['synthetic-drive-id']
