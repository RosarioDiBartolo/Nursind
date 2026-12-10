"""Immutable artifact generations, made visible by one atomic manifest switch."""
import json
from collections import Counter
from shutil import copyfile

from core.drive.io_json import write_json, load_json
from core.drive.fs_utils import atomic_output
from core.pipeline.completion import track_progress
from core.pipeline.progress import progress_operation, current_operation
from core.events.extraction.writers import EVENT_COLUMNS, PAGE_COLUMNS, write_rows_csv
from core.pipeline.fingerprints import fingerprint, file_digest
from core.semantic.models import validate_document
from core.semantic.generation_storage import PROTOCOL, RECEIPT, generation_identity, publish_generation


def manifest(root, stage):
    path = root / stage / 'run_manifest.json'
    if not path.is_file():
        action = {'parsed': 'migrate_semantic.py or parse_documents.py',
                  'effective': 'merge_integrations.py', 'filtered': 'filter_effective.py'}.get(stage, stage)
        raise FileNotFoundError(f'Missing published {stage} manifest: {path}. Run {action} successfully first.')
    return load_json(str(path))


def generation(root, stage, info=None):
    info = info or manifest(root, stage)
    ident = info['generation']
    if len(ident) != 64 or any(c not in '0123456789abcdef' for c in ident):
        raise ValueError('Invalid semantic generation')
    path = root / stage / 'generations' / ident
    if not path.is_dir():
        raise ValueError(f'Missing semantic generation {ident}')
    if info.get('publication_protocol') == PROTOCOL and not (path / RECEIPT).is_file():
        raise ValueError(f'Incomplete semantic generation {ident}')
    return path


def _read_document(folder, key, expected):
    doc = validate_document(load_json(str(folder/'docs'/(fingerprint(key)+'.json'))))
    if doc['document_id'] != key or fingerprint(doc) != expected:
        raise ValueError(f'Canonical document digest mismatch: {key}')
    return doc


def read_documents(root, stage, info=None):
    info = info or manifest(root,stage)
    folder = generation(root, stage, info)
    for key,expected in track_progress(sorted(info['document_hashes'].items()), total=len(info['document_hashes']), stage=f'{stage} | lettura documenti canonici'):
        yield _read_document(folder,key,expected)


def read_page(root, stage, document_id, page_ref, info=None):
    info = info or manifest(root,stage)
    doc = _read_document(generation(root,stage,info),document_id,info['document_hashes'][document_id])
    page = next((p for p in doc['pages'] if p['page_ref']==page_ref),None)
    if page is None:
        raise ValueError(f'Canonical page missing: {page_ref}')
    return page


def input_revision(root):
    folder = root / 'events'
    if (folder/'.publication/pending.json').exists():
        raise ValueError('Parser publication incomplete')
    names = ('events.csv','pages.csv','page_evidence.jsonl','run_manifest.json')
    return fingerprint({n:file_digest(folder/n) if (folder/n).exists() else None for n in names})


def _publish(root, stage, documents, metadata, report=None):
    docs = sorted(documents, key=lambda d: d['document_id'])
    for doc in track_progress(docs, total=len(docs), stage=f'{stage} | validazione documenti'):
        validate_document(doc)
    hashes = {doc['document_id']:fingerprint(doc) for doc in track_progress(docs, total=len(docs), stage=f'{stage} | hash documenti')}
    if len(hashes)!=len(docs):
        raise ValueError('Duplicate document identity')
    ident = generation_identity([stage, hashes, metadata, report])
    base = root / stage
    reused = 0
    info = {'schema_version':1,'stage':stage,'generation':ident,
            'document_hashes':hashes,**metadata,'publication_protocol':PROTOCOL}
    expected = ['docs/'+fingerprint(key)+'.json' for key in hashes]
    expected.extend(['events.csv','pages.csv','gap_report.jsonl','gap_summary.json'])
    if report is not None:
        expected.append('merge_report.json')

    def build(out):
        nonlocal reused
        # Read the previous pointer under the stage writer lease.
        previous = manifest(root, stage) if (base/'run_manifest.json').exists() else None
        (out/'docs').mkdir(parents=True, exist_ok=True)
        events, pages, gaps = [], [], []
        for doc in track_progress(docs, total=len(docs), stage=f'{stage} | scrittura documenti'):
            key = doc['document_id']
            name = fingerprint(key)+'.json'
            path = out/'docs'/name
            if previous and previous.get('document_hashes',{}).get(key)==hashes[key]:
                old_path = generation(root,stage,previous)/'docs'/name
                if old_path.is_file() and fingerprint(load_json(str(old_path)))==hashes[key]:
                    copyfile(old_path,path)
                    reused += 1
                else:
                    write_json(str(path),doc)
            else:
                write_json(str(path),doc)
            for page in doc['pages']:
                events.extend(e['value'] for e in page['entities'] if e['type']=='event')
                pages.append(page['page_record'])
                gaps.extend(page['gaps'])
        # Order is part of the legacy compatibility contract (see parser ordinal).
        current_operation().phase(f'{stage} | ordinamento e scrittura CSV ({len(events)} eventi, {len(pages)} pagine)')
        events.sort(key=lambda e: (e.get('_semantic_order', 10**30), e['event_id']))
        pages.sort(key=lambda p: p.get('_semantic_order', 0))
        write_rows_csv(rows=events, columns=EVENT_COLUMNS, out_csv=out/'events.csv')
        write_rows_csv(rows=pages, columns=PAGE_COLUMNS, out_csv=out/'pages.csv')
        with atomic_output(out/'gap_report.jsonl', encoding='utf-8') as stream:
            for gap in track_progress(gaps, total=len(gaps), stage=f'{stage} | scrittura lacune'):
                stream.write(json.dumps(gap, ensure_ascii=False)+'\n')
        write_json(str(out/'gap_summary.json'),dict(Counter(g['status'] for g in gaps)))
        if report is not None:
            write_json(str(out/'merge_report.json'),report)
    if publish_generation(root, stage, info, expected, build):
        reused = len(docs)
    current_operation().finish(details=f"documenti={len(docs)} | riusati={reused} | nuovi={len(docs)-reused} | output={base / 'run_manifest.json'}")
    return info


def publish(root, stage, documents, metadata, report=None):
    with progress_operation(f'{stage} | pubblicazione generazione') as progress:
        result = _publish(root, stage, documents, metadata, report)
        return result
