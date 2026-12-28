"""The block dashboard uses operational summary counts, including partial states."""
from fastapi.testclient import TestClient
from conftest import detached_fixture_catalog
from api.server import create_app
from api.security import SecuritySettings

from core.explorer.block_overview import workload
from core.workspace.store import Workspace
from core.workspace.migrate import import_block
from core.semantic.merge import merge_integrations
from core.semantic.parsing import publish_parsed
from core.semantic.publication import published_summary, read_documents
from test_inspector_refresh import server
from test_semantic_pipeline import publish
from test_manual_period import setup


def test_block_counts_follow_delivery_and_refresh_after_manual_review(tmp_path):
    root = tmp_path/'Block'
    a, b = root/'A'/'artifacts', root/'Nested'/'B'/'artifacts'
    publish(a, page_count=2)
    publish_parsed(a)
    info = merge_integrations(a)
    publish(b, resolved=True)
    parsed = publish_parsed(b)
    (root/'Unknown'/'artifacts'/'documents/docs').mkdir(parents=True)
    ws=Workspace(tmp_path/'.workspace.sqlite')
    report=import_block(ws,tmp_path,'Block')
    assert report['counts']['imported']==2 and report['counts']['missing_parsed']==1
    catalog = detached_fixture_catalog(tmp_path)
    data = catalog.block_overview('Block')
    # A pre-activation import cannot authorize automatic recovery from issue counts.
    assert data['totals']['recovery_pages'] == 0
    with ws.transaction(write=True) as db:
        db.execute("""UPDATE explorer_projection SET payload=json_set(payload,
            '$.operational_queue_eligible',json('true'))
            WHERE lot='Block/A/artifacts' AND stage='effective'""")
    data = catalog.block_overview('Block')
    expected = published_summary(a, info)
    by_name = {r['name']:r for r in data['lots']}
    first = by_name['A']
    assert first['counts']['recovery_pages'] == expected['delivery']['pages']
    assert first['counts']['pages'] == 2
    assert first['counts']['employees'] == 1
    assert first['counts']['documents'] == 1
    assert by_name['Nested/B']['status'] == 'current'
    assert by_name['Nested/B']['counts']['recovery_pages'] == published_summary(b, parsed)['delivery']['pages']
    assert by_name['Unknown']['counts'] is None
    assert by_name['Unknown']['status']=='not_imported'
    assert data['known_lots'] == 2 and data['lot_count'] == 3
    assert data['totals']['employees'] == 2  # identities scoped to lot
    assert data['totals']['documents'] == 2
    assert data['totals']['pages'] == 3
    assert data['totals']['recovery_pages'] == 2

    doc = next(read_documents(a,'effective'))
    ws.set_review('Block/A/artifacts',doc['pages'][0]['page_ref'],True)
    updated = catalog.block_overview('Block')
    assert updated['totals']['recovery_pages'] == 0
    assert updated['lots'][0]['counts']['recovery_pages'] == 0

    with TestClient(create_app(tmp_path, tmp_path / "state", SecuritySettings(), catalog=catalog),
                    base_url="http://localhost") as client:
        response = client.get("/api/block-overview?block=Block")
        assert response.status_code == 200
        assert response.json() == updated


def test_manual_period_updates_dashboard_immediately(tmp_path):
    root = tmp_path/'Block'/'A'/'artifacts'
    doc, _ = setup(root)
    ws=Workspace(tmp_path/'.workspace.sqlite')
    import_block(ws,tmp_path,'Block')
    catalog = detached_fixture_catalog(tmp_path)
    before = catalog.block_overview('Block')['lots'][0]
    ws.set_period('Block/A/artifacts',doc['pages'][0]['page_ref'],'2020-11')
    updated = catalog.block_overview('Block')['lots'][0]
    assert updated['status']=='current'
    assert updated['pending_periods']==0
    assert updated['counts']['critical_issues'] < before['counts']['critical_issues']


def test_workload_hint_distinguishes_volume_ratio_and_technical_failures():
    def counts(pages, recovery, docs=0):
        return dict(pages=pages,recovery_pages=recovery,documents_without_page=docs)
    assert workload(None) == 'unknown'
    assert workload(counts(1000,0)) == 'clear'
    assert workload(counts(10000,100)) == 'high'
    assert workload(counts(20,2)) == 'high'
    assert workload(counts(1000,1)) == 'remaining'
    assert workload(counts(0,0,1)) == 'remaining'


def test_block_and_page_requests_share_one_operational_summary(tmp_path, monkeypatch):
    from core.explorer import summary_cache
    root = tmp_path/'Block'/'A'/'artifacts'
    publish(root)
    publish_parsed(root)
    effective = merge_integrations(root)
    calls = []
    original = summary_cache.published_summary

    def counted(root, info):
        calls.append(info['generation'])
        return original(root, info)

    monkeypatch.setattr(summary_cache, 'published_summary', counted)
    catalog = detached_fixture_catalog(tmp_path)
    overview=catalog.block_overview('Block')
    assert overview['lots'][0]['status']=='not_imported'
    assert overview['lots'][0]['counts'] is None
    lot = 'Block/A/artifacts'
    version = catalog.revision(lot)
    implicit = catalog.index(lot, 'effective', None, version)
    explicit = catalog.index(lot, 'effective', effective['generation'], version)
    assert implicit is explicit
    assert calls == []
    assert implicit.persistent
