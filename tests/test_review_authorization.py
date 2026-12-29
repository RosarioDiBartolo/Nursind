"""Manual page state controls admission, independently of protected entities."""
import csv
import json
from zipfile import ZipFile

import pytest

from core.integration.distributed import generate
from core.integration.service import snapshot, submit
from core.semantic.parsing import publish_parsed
from core.semantic.merge import merge_integrations
from core.semantic.publication import read_documents
from test_distributed_review import setup_lot
from test_integration_cli import batch
from test_page_revisions import change
from test_semantic_pipeline import REF


@pytest.mark.parametrize('origin', ['ai_integration', 'manual_integration'])
def test_manual_close_rejects_pending_batch_and_reset_readmits(tmp_path, origin):
    root, row = setup_lot(tmp_path, 'LOT')
    row.pop('word_indices')
    row['bbox'] = '[50,20,70,25]'
    path = batch(tmp_path, [row])
    assert submit(root, path, ingest=False)['accepted'] == 1
    change(root, 'COMPLETE')
    for ingest in (False, True):
        report = submit(root, path, ingest=ingest, origin=origin)
        assert report['counts'] == {'PAGE_NOT_ALLOWED': 1}
        assert report['persisted'] == 0
    change(root, None, reset=True)
    assert submit(root, path, ingest=True, origin=origin)['persisted'] == 1
    change(root, 'COMPLETE')
    merge_integrations(root)
    assert snapshot(root)['history'][0]['status'] == 'active'


def test_reopened_parser_page_exports_accepts_addition_and_protects_parser(tmp_path):
    root, row = setup_lot(tmp_path, 'LOT')
    row.pop('word_indices')
    row['bbox'] = '[50,20,70,25]'
    path = root / 'events/pages.csv'
    with path.open(newline='', encoding='utf-8-sig') as stream:
        reader = csv.DictReader(stream)
        fields = reader.fieldnames
        pages = list(reader)
    # A legacy COMPLETE label alone cannot close an unresolved physical punch.
    pages[0]['quality_state'] = 'COMPLETE'
    with path.open('w', newline='', encoding='utf-8') as stream:
        writer = csv.DictWriter(stream, fields)
        writer.writeheader()
        writer.writerows(pages)
    publish_parsed(root)
    assert snapshot(root)['pages']
    pages[0]['quality_reasons'] = ''
    with path.open('w', newline='', encoding='utf-8') as stream:
        writer = csv.DictWriter(stream, fields)
        writer.writeheader()
        writer.writerows(pages)
    evidence_path = root / 'events/page_evidence.jsonl'
    evidence = json.loads(evidence_path.read_text(encoding='utf-8'))
    evidence['punches'] = []
    evidence_path.write_text(json.dumps(evidence) + '\n', encoding='utf-8')
    publish_parsed(root)
    assert not snapshot(root)['pages']
    original = next(read_documents(root, 'parsed'))['pages'][0]
    change(root, 'UNRECOGNIZED')
    view, = snapshot(root)['pages']
    assert view['page']['quality_state'] == 'COMPLETE'
    generated = generate(tmp_path, lot='LOT')
    assert generated['pages'] == 1 and not generated['export_errors']
    with ZipFile(generated['batches'][0]['zip']) as archive:
        manifest = json.loads(archive.read('manifest.json'))
        context = json.loads(archive.read(manifest['pages'][0]['context']))
        assert context['review_policy']['can_review']
    proposal = dict(row, revision=view['revision'], target='new-event:row-date:2020-11-12:1')
    path = batch(tmp_path, [proposal])
    assert submit(root, path, ingest=False, anchored_contract=True)['accepted'] == 1
    assert submit(root, path, ingest=True, anchored_contract=True)['persisted'] == 1
    merge_integrations(root)
    page = next(read_documents(root, 'effective'))['pages'][0]
    assert len([e for e in page['entities'] if e['type'] == 'event']) == 2
    for entity in original['entities']:
        assert entity in page['entities']
    assert next(read_documents(root, 'parsed'))['pages'][0] == original
    protected = dict(proposal, time='07:30', direction='U')
    assert submit(root, batch(tmp_path, [protected]), ingest=True)['rejected'] == 1
    change(root, None, reset=True)
    assert not snapshot(root)['pages']
    assert snapshot(root)['history'][0]['status'] == 'active'
    change(root, 'COMPLETE')
    assert submit(root, batch(tmp_path, [proposal]), ingest=True)['counts'] == {'PAGE_NOT_ALLOWED': 1}
    merge_integrations(root)
    assert snapshot(root)['history'][0]['status'] == 'active'
    # A new canonical revision invalidates the historical admission receipt,
    # even with the same PDF and an otherwise still usable synthetic target.
    pages[0]['quality_reasons'] = 'updated_parser_evidence'
    with (root / 'events/pages.csv').open('w', newline='', encoding='utf-8') as stream:
        writer = csv.DictWriter(stream, fields)
        writer.writeheader()
        writer.writerows(pages)
    publish_parsed(root)
    assert snapshot(root)['history'][0]['status'] == 'conflicting'
    # The new quality reason itself opens a gap. A changed sealed row with
    # no open gap must also invalidate the old, page-specific permission.
    assert snapshot(root)['pages']
    pages[0]['quality_reasons'] = ''
    with (root / 'events/pages.csv').open('w', newline='', encoding='utf-8') as stream:
        writer = csv.DictWriter(stream, fields)
        writer.writeheader()
        writer.writerows(pages)
    evidence['rows'][0]['text'] = '12 E07:30  U14:00'
    evidence_path.write_text(json.dumps(evidence) + '\n', encoding='utf-8')
    publish_parsed(root)
    assert snapshot(root)['history'][0]['status'] == 'conflicting'
    assert not snapshot(root)['pages']


def test_closed_page_rejects_observations(tmp_path):
    root, row = setup_lot(tmp_path, 'LOT')
    row.pop('word_indices')
    row['bbox'] = '[50,20,70,25]'
    change(root, 'EMPTY_VALID')
    path = tmp_path / 'observations.json'
    path.write_text(json.dumps({'schema': 'nursind.observations.v1', 'observations': [
        {'page_ref': REF, 'revision': row['revision'], 'time': '14:00', 'direction': 'U',
         'spatial_anchor': {'coordinate_space': 'pdf_rendered_normalized_top_left',
                            'bbox': [.5, .1, .7, .125]}}]}))
    assert submit(root, path, ingest=True)['counts'] == {'PAGE_NOT_ALLOWED': 1}


def test_v2_manual_close_blocks_receipt_before_merge(tmp_path):
    root, _ = setup_lot(tmp_path, 'LOT')
    view, = snapshot(root)['pages']
    path = tmp_path / 'answer.json'
    page = dict(page_ref=REF, revision=view['revision'], source_digest=view['page']['source_digest'],
                status='ok', observations=[dict(type='event', time='14:00', direction='U')])
    path.write_text(json.dumps(dict(schema='nursind.observations.v2', source=dict(type='ai'), pages=[page])))
    assert submit(root, path, ingest=False)['accepted'] == 2
    change(root, 'COMPLETE')
    report = submit(root, path, ingest=True)
    assert report['counts'] == {'PAGE_NOT_ALLOWED': 2} and not report['persisted']
    change(root, None, reset=True)
    assert submit(root, path, ingest=False)['accepted'] == 2
