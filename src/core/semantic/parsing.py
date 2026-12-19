"""Publish the semantic interpretation of existing parser outputs without OCR."""
from collections import defaultdict
from dataclasses import asdict
import csv

from core.integration.catalog import catalogue
from core.pipeline.completion import track_progress
from core.pipeline.progress import progress_operation, current_operation
from core.pipeline.task_store import run_lease
from core.semantic.convert import build_page
from core.semantic.input_coverage import verify_inputs
from core.semantic.models import ParsedDocument
from core.semantic.page_state import refresh_state
from core.semantic.publication import input_revision, publish


def publish_from_directory(root, directory):
    current_operation().phase('Parse Documents | acquisizione lock artefatti')
    with run_lease(directory/'.event-writer.lock'):
        current_operation().phase('Parse Documents | verifica revisione e catalogo')
        revision = input_revision(root, directory=directory)
        views = catalogue(root, include_semantic=True, verify_pdf=False, directory=directory)
        verify_inputs(root, (view['page'] for view in views.values()))
        with (directory/'events.csv').open(encoding='utf-8-sig',newline='') as stream:
            order = {}
            for i,row in enumerate(track_progress(csv.DictReader(stream), total=None, stage='Parse Documents | indicizzazione eventi')):
                if row['event_id'] in order:
                    raise ValueError('Duplicate parser event identity')
                order[row['event_id']] = i
        grouped = defaultdict(list)
        for ordinal, view in enumerate(track_progress(views.values(), total=len(views), stage='Parse Documents | conversione pagine')):
            evidence = view.pop('semantic_evidence')
            view.pop('semantic_layout')
            layout = view.get('spatial_context', {})
            origin = view.pop('semantic_origin')
            page = view['page']
            parsed = build_page(page, evidence, view['protected_events'], layout, origin, view)
            parsed['page_record'] = {**page, '_semantic_order':ordinal}
            for e in parsed['entities']:
                if e['type']=='event':
                    e['value'] = {**e['value'], '_semantic_order':order[e['value']['event_id']]}
            parsed['integration_context'] = view
            refresh_state(parsed)
            parsed['quality']['parsed_state'] = parsed['quality']['functional_state']
            grouped[page['source_doc_json']].append(parsed)
        current_operation().phase("Parse Documents | assemblaggio documenti")
        docs = [asdict(ParsedDocument(key, pages[0]['page_record'].get('source_digest'), pages))
                for key,pages in grouped.items()]
        current_operation().phase('Parse Documents | verifica revisione finale')
        if input_revision(root, directory=directory) != revision:
            raise RuntimeError('Parser publication changed during migration')
        return publish(root, 'parsed', docs, {'parser_revision':revision})


def publish_parsed(root):
    with progress_operation(f'Parse Documents | {root}') as progress:
        from core.semantic.source import parser_lock
        with run_lease(parser_lock(root)):
            result = publish_from_directory(root, root / 'events')
        progress.finish(details=f"documenti={len(result['document_hashes'])} | output={root / 'parsed/run_manifest.json'}")
        return result
