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
    with pytest.raises(SourcePDFError):
        cache.get(payload,source,None,3,160)
    with pytest.raises(SourcePDFError):
        cache.get({'extraction':{'source_sha256':'invalid'}},source,None,1,160)
