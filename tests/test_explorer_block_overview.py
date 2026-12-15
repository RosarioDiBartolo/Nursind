"""The block dashboard uses operational summary counts, including partial states."""
import io
import json
from unittest.mock import Mock

from core.explorer.block_overview import workload
from core.semantic.manual_gap_review import submit_review
from core.semantic.merge import merge_integrations
from core.semantic.parsing import publish_parsed
from core.semantic.publication import published_summary, read_documents
from test_inspector_refresh import server
from test_semantic_pipeline import publish
from test_manual_period import setup, save


def test_block_counts_follow_delivery_and_refresh_after_manual_review(tmp_path):
    root = tmp_path/'Block'
    a, b = root/'A'/'artifacts', root/'Nested'/'B'/'artifacts'
    publish(a, page_count=2)
    publish_parsed(a)
    info = merge_integrations(a)
    publish(b, resolved=True)
    parsed = publish_parsed(b)
    (root/'Unknown'/'artifacts'/'documents/docs').mkdir(parents=True)
    catalog = server.Catalog(tmp_path)
    data = catalog.block_overview('Block')
    expected = published_summary(a, info)
    by_name = {r['name']:r for r in data['lots']}
    first = by_name['A']
    assert first['counts']['recovery_pages'] == expected['delivery']['pages']
    assert first['counts']['pages'] == 2
    assert first['counts']['employees'] == 1
    assert first['counts']['documents'] == 1
    assert by_name['Nested/B']['status'] == 'parsed_only'
    assert by_name['Nested/B']['counts']['recovery_pages'] == published_summary(b, parsed)['delivery']['pages']
    assert by_name['Unknown']['counts'] is None
    assert data['known_lots'] == 2 and data['lot_count'] == 3
    assert data['totals']['employees'] == 2  # identities scoped to lot
    assert data['totals']['documents'] == 2
    assert data['totals']['pages'] == 3
    assert data['totals']['recovery_pages'] == 2

    doc = next(read_documents(a,'effective'))
    submit_review(a,document_id=doc['document_id'],page_ref=doc['pages'][0]['page_ref'],
                  expected_generation=info['generation'],checked=True)
    updated = catalog.block_overview('Block')
    assert updated['totals']['recovery_pages'] == 1
    assert updated['lots'][0]['counts']['recovery_pages'] == 1

    handler = server.make_handler(catalog)
    sock = Mock()
    sock.makefile.return_value = io.BytesIO(b'GET /api/block-overview?block=Block HTTP/1.0\r\n\r\n')
    handler(sock, ('127.0.0.1', 42), Mock())
    response = b''.join(call.args[0] for call in sock.sendall.call_args_list)
    head, body = response.split(b'\r\n\r\n',1)
    assert int(head.split()[1]) == 200
    assert json.loads(body) == updated


def test_pending_periods_keep_last_published_counts(tmp_path):
    root = tmp_path/'Block'/'A'/'artifacts'
    doc, info = setup(root)
    catalog = server.Catalog(tmp_path)
    before = catalog.block_overview('Block')['lots'][0]
    save(root,doc,info)
    pending = catalog.block_overview('Block')['lots'][0]
    assert pending['status'] == 'pending_periods'
    assert pending['pending_periods'] == 1
    assert pending['counts'] == before['counts']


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
    catalog = server.Catalog(tmp_path)
    catalog.block_overview('Block')
    lot = 'Block/A/artifacts'
    version = catalog.revision(lot)
    implicit = catalog.index(lot, 'effective', None, version)
    explicit = catalog.index(lot, 'effective', effective['generation'], version)
    assert implicit is explicit
    assert calls == []
    assert implicit.persistent
