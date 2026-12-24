"""Persistent Explorer read model: exact operational selection without canonical scans."""
import json
from conftest import detached_fixture_catalog
from pathlib import Path

import pytest

from core.explorer.index_store import index_path, indexed_projection, current_index
from core.explorer.index_recovery import rebuild_lot
from core.explorer.review import ReviewIndex
from core.semantic.manual_gap_review import submit_review
from core.semantic.merge import merge_integrations
from core.semantic.parsing import publish_parsed
from core.semantic.publication import published_summary, read_documents
from test_inspector_refresh import server
from test_manual_period import setup
from test_semantic_pipeline import publish


def test_index_is_built_by_pipeline_and_preserves_delivery_counts(tmp_path):
    root = tmp_path/'lot'
    doc, effective = setup(root, pages=2)
    assert index_path(root,'parsed').is_file()
    assert current_index(root,effective)
    records, summary = indexed_projection(root,effective)
    expected = published_summary(root,effective)
    assert summary == {**{k:expected[k] for k in ('delivery','delivery_files','delivery_priorities')},
                       'coverage':{k:expected['coverage'][k] for k in ('employees','documents','pages')}}
    assert len(records)==2
    assert all(r['row']['calendar']==[] for r in records)
    for record in records:
        assert record['row']['ready_by_origin']=={}
        assert record['row']['event_coverage']['not_recovered']==2


def test_new_catalog_and_detail_never_rebuild_from_canonical_documents(tmp_path, monkeypatch):
    from core.explorer import index_store, summary_cache
    import core.semantic.publication as publication
    root = tmp_path/'Block'/'A'/'artifacts'
    publish(root, page_count=2)
    publish_parsed(root)
    info = merge_integrations(root)
    old = ReviewIndex(root,'effective',info)
    expected = old.query(dict(view='to-review',source='review'))
    def forbidden(*args, **kwargs):
        raise AssertionError('Unexpected canonical scan or summary recomputation')
    monkeypatch.setattr(publication,'read_documents',forbidden)
    monkeypatch.setattr(summary_cache,'published_summary',forbidden)
    index_store._load.cache_clear()
    catalog = detached_fixture_catalog(tmp_path)
    lot='Block/A/artifacts'
    overview=catalog.block_overview('Block')
    assert overview['totals'] is None
    assert overview['lots'][0]['status']=='not_imported'
    result = catalog.explore(dict(lot=lot,stage='effective',source='review',view='to-review'),
                             catalog.revision(lot))
    assert result['rows']==expected['rows']
    detail = catalog.explore(dict(lot=lot,stage='effective',doc='card.json',page='1'),
                             catalog.revision(lot))
    assert detail['semantic']['effective']['calendar'][0]['period']=='2020-11'


def test_manual_review_republishes_functional_state_and_selection(tmp_path, monkeypatch):
    from core.explorer import summary_cache, index_store
    from core.integration.service import snapshot
    from core.semantic.inspection import available_generations
    root = tmp_path/'lot'
    publish(root,page_count=2)
    publish_parsed(root)
    info=merge_integrations(root)
    doc=next(read_documents(root,'effective'))
    def forbidden(*args,**kwargs):
        raise AssertionError('Summary must come from precomputed selections')
    monkeypatch.setattr(summary_cache,'published_summary',forbidden)
    for checked, count in [(True,1),(False,2)]:
        submit_review(root,document_id=doc['document_id'],page_ref=doc['pages'][0]['page_ref'],
                      expected_generation=info['generation'],checked=checked)
        assert available_generations(root)['effective'] is None
        previous=info['generation']
        info=merge_integrations(root)
        assert info['generation'] != previous
        records,summary=indexed_projection(root,info)
        assert summary['delivery']['pages']==count
        assert summary['delivery_files']==published_summary(root,info)['delivery_files']
        expected = {r['row']['ref'] for r in records if r['row']['state']=='REVIEW_REQUIRED'}
        assert expected == {v['page']['page_ref'] for v in snapshot(root)['pages']}
        assert len(expected) == count
    index_store._load.cache_clear()


def test_explicit_recovery_does_not_change_manifests_or_documents(tmp_path):
    root=tmp_path/'lot'
    publish(root)
    publish_parsed(root)
    merge_integrations(root)
    before={stage:(root/stage/'run_manifest.json').read_bytes() for stage in ('parsed','effective')}
    for stage in before:
        index_path(root,stage).unlink()
    result=rebuild_lot(root)
    assert all(not row['reused'] for row in result.values())
    assert all(row['reused'] for row in rebuild_lot(root).values())
    assert all((root/stage/'run_manifest.json').read_bytes()==value for stage,value in before.items())
