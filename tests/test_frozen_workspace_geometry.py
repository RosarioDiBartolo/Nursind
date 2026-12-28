import json

import fitz
import numpy as np
import pytest
from fastapi.testclient import TestClient
from api.server import create_app
from api.security import SecuritySettings
from core.pipeline.fingerprints import file_digest
from core.workspace.store import Workspace, dump
from test_semantic_pipeline import publish, publish_parsed
from core.semantic.merge import merge_integrations


def pixels(raw):
    p=fitz.Pixmap(raw)
    return np.frombuffer(p.samples,dtype=np.uint8).reshape((p.height,p.width,p.n))


def fixture(tmp_path):
    root=tmp_path/'Block'/'lot'; source=tmp_path/'card.pdf'
    with fitz.open() as pdf:
        page=pdf.new_page(width=100,height=200);page.draw_rect(fitz.Rect(5,5,30,40),fill=(1,0,0));pdf.save(source)
    sha=file_digest(source);publish(root,source_digest=sha)
    raw=root/'documents/docs/card.json';payload=json.loads(raw.read_bytes());payload['source']={'local':True,'drive_path':str(source)};raw.write_text(json.dumps(payload))
    publish_parsed(root);merge_integrations(root)
    ws=Workspace(tmp_path/'.workspace.sqlite');ws.initialize();ws.import_lot('Block/lot',root)
    return ws,raw,payload,source,sha


def client(tmp_path):
    return TestClient(create_app(tmp_path,tmp_path/'state',SecuritySettings()),base_url='http://localhost')


def query():
    return dict(lot='Block/lot',stage='effective',doc='card.json',page=1)


def raw_changed(raw,payload):
    layout=payload['layout']['pages'][0];layout['words'][1]['text']='OCR_UNCORRECTED';layout['words'][1]['confidence']=41.5;layout['rotation_ccw']=90
    layout['width'],layout['height']=200,100;raw.write_text(json.dumps(payload))


def anchored(items):
    return [i for i in items if i['kind']=='semantic_gap' and i['boxes']]


def test_frozen_semantic_detail_and_thumbnail_raw_original_are_separate(tmp_path):
    ws,raw,payload,source,sha=fixture(tmp_path);raw_changed(raw,payload)
    with client(tmp_path) as api:
        detail=api.get('/api/explorer',params=query());assert detail.status_code==200,detail.text;d=detail.json()
        assert d['layout_source']=='semantic' and d['semantic_layout_verified'] and not d['raw_layout_matches_semantic']
        assert d['semantic']['parsed']['layout_matches'] and d['semantic']['effective']['layout_matches']
        assert anchored(d['semantic']['parsed']['items'])
        assert (d['width'],d['height'],d['rotation_ccw'])==(100,200,0)
        assert any(w['label']=='E07:30' for w in d['overlays'])
        token=next(w for w in d['overlays'] if w['label']=='E07:30')
        assert d['frame_status']=='verified' and token['layout_revision']==d['layout_revision']
        assert api.get('/api/pdf',params=dict(query(),expected_source_sha256='0'*64)).status_code==409
        assert token['word_index']==20 and token['confidence'] is None
        raw_view=api.get('/api/explorer',params=dict(query(),layout_source='raw')).json()
        assert raw_view['layout_source']=='raw' and raw_view['semantic_layout_verified'] and not raw_view['raw_layout_matches_semantic']
        assert not raw_view['semantic']['parsed']['layout_matches'] and not raw_view['semantic']['effective']['layout_matches']
        assert not any(i['boxes'] for i in raw_view['semantic']['effective']['items'])
        assert any(w['label']=='OCR_UNCORRECTED' for w in raw_view['overlays'])
        raw_token=next(w for w in raw_view['overlays'] if w['label']=='OCR_UNCORRECTED')
        assert raw_view['frame_status']=='mismatch' and raw_token['id']!=token['id']
        assert raw_token['word_index']==20 and raw_token['confidence']==41.5
        assert (raw_view['width'],raw_view['height'],raw_view['rotation_ccw'])==(200,100,90)
        params=dict(query(),width=320);semantic=api.get('/api/thumbnail',params=params);raw_thumb=api.get('/api/thumbnail',params=dict(params,layout_source='raw'));original=api.get('/api/thumbnail',params=dict(params,orientation='original'))
        assert semantic.status_code==raw_thumb.status_code==original.status_code==200
        assert semantic.headers['X-OCR-Rotation-CCW']==original.headers['X-OCR-Rotation-CCW']=='0'
        assert raw_thumb.headers['X-OCR-Rotation-CCW']=='90'
        assert np.array_equal(pixels(semantic.content),pixels(original.content))
        assert np.array_equal(pixels(raw_thumb.content),np.rot90(pixels(original.content)))
        assert api.get('/api/thumbnail',params=dict(params,layout_source='invalid')).status_code==400
    assert file_digest(source)==sha


def test_uncorrupted_raw_and_frozen_control_keep_existing_boxes(tmp_path):
    ws,raw,payload,source,sha=fixture(tmp_path)
    with client(tmp_path) as api:
        a=api.get('/api/explorer',params=query()).json();b=api.get('/api/explorer',params=dict(query(),layout_source='raw')).json()
        assert a['semantic_layout_verified'] and a['raw_layout_matches_semantic']
        assert b['semantic_layout_verified'] and b['raw_layout_matches_semantic']
        assert a['semantic']['effective']['items']==b['semantic']['effective']['items']
        assert anchored(a['semantic']['parsed']['items'])


@pytest.mark.parametrize('bad',('hash','dimensions','rotation','effective'))
def test_corrupted_frozen_geometry_never_draws_semantic_or_guesses_thumbnail(tmp_path,bad):
    ws,raw,payload,source,sha=fixture(tmp_path);raw_changed(raw,payload)
    with ws.transaction(write=True) as db:
        ref,p=db.execute("SELECT ref,payload FROM pages WHERE lot='Block/lot'").fetchone();p=json.loads(p)
        if bad=='hash':p['integration_context']['spatial_context']['words'][0]['text']='corrupted'
        elif bad=='dimensions':p['geometry']['width']+=1
        elif bad=='rotation':p['geometry']['rotation_ccw']=45
        else:
            import zlib
            d=json.loads(zlib.decompress(db.execute("SELECT payload FROM detail_projection WHERE lot='Block/lot'").fetchone()[0]));d['page']['geometry']['height']+=1
            db.execute("UPDATE detail_projection SET payload=? WHERE lot='Block/lot'",(zlib.compress(dump(d).encode()),))
        db.execute("UPDATE pages SET payload=? WHERE lot='Block/lot' AND ref=?",(dump(p),ref))
    with client(tmp_path) as api:
        d=api.get('/api/explorer',params=query()).json();assert d['layout_source']=='unverified' and not d['semantic_layout_verified']
        assert not d['overlays'] and d['rotation_ccw'] is None
        assert not d['semantic']['parsed']['layout_matches'] and not d['semantic']['effective']['layout_matches']
        assert not any(i['boxes'] for i in d['semantic']['effective']['items'])
        params=dict(query(),width=320);assert api.get('/api/thumbnail',params=params).status_code==409
        o=api.get('/api/thumbnail',params=dict(params,orientation='original'));assert o.status_code==200 and o.headers['X-OCR-Rotation-CCW']=='unknown'
        assert api.get('/api/thumbnail',params=dict(params,layout_source='raw')).status_code==200


def test_source_mismatch_fails_closed_even_raw(tmp_path):
    ws,raw,payload,source,sha=fixture(tmp_path);payload['extraction']['source_sha256']='unrelated';raw.write_text(json.dumps(payload))
    with client(tmp_path) as api:
        for source in ('semantic','raw'):
            assert api.get('/api/explorer',params=dict(query(),layout_source=source)).status_code==409
            assert api.get('/api/thumbnail',params=dict(query(),layout_source=source,width=320)).status_code==409


def change_contexts(ws, transform):
    import zlib
    with ws.transaction(write=True) as db:
        ref,p=db.execute("SELECT ref,payload FROM pages WHERE lot='Block/lot'").fetchone();p=json.loads(p)
        detail=json.loads(zlib.decompress(db.execute("SELECT payload FROM detail_projection WHERE lot='Block/lot'").fetchone()[0]))
        transform(p);transform(detail['page'])
        db.execute("UPDATE pages SET payload=? WHERE lot='Block/lot' AND ref=?",(dump(p),ref))
        db.execute("UPDATE detail_projection SET payload=? WHERE lot='Block/lot' AND ref=?",(zlib.compress(dump(detail).encode()),ref))


def test_legacy_absent_context_only_uses_exact_hash_verified_raw(tmp_path):
    ws,raw,payload,source,sha=fixture(tmp_path)
    change_contexts(ws,lambda p:p['integration_context'].pop('spatial_context'))
    with client(tmp_path) as api:
        d=api.get('/api/explorer',params=query()).json()
        assert d['semantic_layout_verified'] and d['semantic_layout_origin']=='legacy_raw_verified'
        assert d['semantic']['parsed']['layout_matches'] and anchored(d['semantic']['parsed']['items'])
        assert api.get('/api/thumbnail',params=dict(query(),width=320)).headers['X-OCR-Rotation-CCW']=='0'
    # Once raw is changed, a legacy missing context is not silently rebound.
    raw_changed(raw,payload)
    with client(tmp_path) as api:
        d=api.get('/api/explorer',params=query()).json();assert not d['semantic_layout_verified'] and not d['overlays']
        o=api.get('/api/thumbnail',params=dict(query(),width=320));assert o.status_code==200 and o.headers['X-OCR-Rotation-CCW']=='unknown'


@pytest.mark.parametrize('angle', [0, 180, None])
def test_inspector_only_derives_display_rotation_with_exact_proof(tmp_path, monkeypatch, angle):
    from core.semantic.anchors import geometry
    from core.workspace import inspector_orientation
    ws,raw,payload,source,sha=fixture(tmp_path)
    def omit(page):
        layout=page['integration_context']['spatial_context']
        layout.pop('rotation_ccw', None)
        page['geometry']=geometry(layout)
        for item in page.get('gaps', []):
            item['anchor']['layout_revision']=page['geometry']['layout_revision']
    change_contexts(ws,omit)
    calls=[]
    def proof(path,digest,number,layout):
        assert path==ws.path and digest==sha and number==1
        calls.append(geometry(layout)['layout_revision'])
        return angle
    monkeypatch.setattr(inspector_orientation,'display_angle',proof)
    with client(tmp_path) as api:
        d=api.get('/api/explorer',params=query()).json()
        assert len(calls)==1
        if angle is None:
            assert not d['semantic_layout_verified'] and not d['overlays']
        else:
            assert d['rotation_ccw']==angle and d['frame_status']=='verified'
            assert d['semantic_layout_origin']=='verified_pdf_alignment'
            assert d['layout_revision']==calls[0] and d['overlays']
            assert d['semantic']['parsed']['layout_matches']
            assert d['semantic']['effective']['layout_matches'] and anchored(d['semantic']['effective']['items'])
        api.get('/api/explorer',params=dict(query(),layout_source='raw'))
        assert len(calls)==1


def test_explicit_unknown_rotation_preserves_original_view_without_semantic_boxes(tmp_path):
    from core.semantic.anchors import geometry
    ws,raw,payload,source,sha=fixture(tmp_path)
    payload['layout']['pages'][0]['rotation_ccw']=None;raw.write_text(json.dumps(payload))
    def unknown(page):
        layout=page['integration_context']['spatial_context'];layout['rotation_ccw']=None;page['geometry']=geometry(layout)
    change_contexts(ws,unknown)
    with client(tmp_path) as api:
        d=api.get('/api/explorer',params=query()).json();assert not d['semantic_layout_verified'] and not d['overlays']
        thumb=api.get('/api/thumbnail',params=dict(query(),width=320));original=api.get('/api/thumbnail',params=dict(query(),width=320,orientation='original'))
        assert thumb.status_code==original.status_code==200 and thumb.headers['X-OCR-Rotation-CCW']=='unknown'
        assert np.array_equal(pixels(thumb.content),pixels(original.content))


def test_stale_projection_policy_and_missing_effective_do_not_block_physical_thumbnail(tmp_path):
    ws,raw,payload,source,sha=fixture(tmp_path)
    with ws.transaction(write=True) as db:db.execute("UPDATE lots SET projection_policy='stale' WHERE id='Block/lot'")
    with client(tmp_path) as api:
        assert api.get('/api/explorer',params=query()).status_code==409
        assert api.get('/api/thumbnail',params=dict(query(),width=320)).status_code==200
    with ws.transaction(write=True) as db:db.execute("DELETE FROM detail_projection WHERE lot='Block/lot'")
    with client(tmp_path) as api:
        thumb=api.get('/api/thumbnail',params=dict(query(),width=320));assert thumb.status_code==200 and thumb.headers['X-OCR-Rotation-CCW']=='unknown'
        assert api.get('/api/thumbnail',params=dict(query(),width=320,layout_source='raw')).status_code==200
        assert api.get('/api/thumbnail',params=dict(query(),width=320,orientation='original')).status_code==200


def test_nonempty_corrupt_context_never_falls_back_to_matching_raw(tmp_path):
    ws,raw,payload,source,sha=fixture(tmp_path)
    def corrupt(p):p['integration_context']['spatial_context']['words'][0]['text']='bad'
    change_contexts(ws,corrupt)
    with client(tmp_path) as api:
        d=api.get('/api/explorer',params=query()).json();assert not d['semantic_layout_verified'] and not d['overlays']
        assert api.get('/api/thumbnail',params=dict(query(),width=320)).status_code==409


@pytest.mark.parametrize('change,status', [
    ({'rotation_ccw':None}, 'unknown'), ({'rotation_ccw':False}, 'unsupported'),
    ({'deskew_angle':1.5}, 'unsupported'), ({'width':0}, 'unknown'),
])
def test_unverified_coordinate_frames(change, status):
    from core.workspace.semantic_geometry import frame_status
    layout = dict(width=100, height=200, rotation_ccw=0)
    layout.update(change)
    assert frame_status(layout) == status
