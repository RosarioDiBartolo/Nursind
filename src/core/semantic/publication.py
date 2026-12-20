"""Immutable artifact generations, made visible by one atomic manifest switch."""
import json
from core.semantic.gap_summary import VERSION, payload, summarize
from core.semantic.delivery_gaps import failures, revision, manual_pages
from shutil import copyfile

from core.drive.io_json import write_json, load_json
from core.drive.fs_utils import atomic_output
from core.pipeline.completion import track_progress
from core.pipeline.progress import progress_operation, current_operation
from core.events.extraction.writers import EVENT_COLUMNS, PAGE_COLUMNS, write_rows_csv
from core.pipeline.fingerprints import fingerprint, file_digest
from core.semantic.models import validate_document, event_pairing_status
from core.semantic.generation_storage import PROTOCOL, RECEIPT, generation_identity, publish_generation, receipt_files


def manifest(root, stage):
    path = root / stage / 'run_manifest.json'
    if not path.is_file():
        action = {'parsed': 'parse_documents.py (or --recover-publication)',
                  'effective': 'merge_integrations.py', 'filtered': 'filter_events.py'}.get(stage, stage)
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
    if stage == 'parsed' and info.get('storage') == 'sqlite':
        from core.workspace.parsed import read_sqlite
        yield from read_sqlite(root, info)
        return
    folder = generation(root, stage, info)
    for key,expected in track_progress(sorted(info['document_hashes'].items()), total=len(info['document_hashes']), stage=f'{stage} | lettura documenti canonici'):
        yield _read_document(folder,key,expected)


def read_page(root, stage, document_id, page_ref, info=None):
    info = info or manifest(root,stage)
    subset = dict(info, document_hashes={document_id:info['document_hashes'][document_id]})
    doc, = read_documents(root, stage, subset)
    page = next((p for p in doc['pages'] if p['page_ref']==page_ref),None)
    if page is None:
        raise ValueError(f'Canonical page missing: {page_ref}')
    return page


def parser_input_digests(folder):
    if (folder/'.publication/pending.json').exists():
        raise ValueError('Parser publication incomplete')
    names = ('events.csv','pages.csv','page_evidence.jsonl','run_manifest.json')
    return {n:file_digest(folder/n) if (folder/n).is_file() else None for n in names}


def input_revision(root, *, directory=None):
    return fingerprint(parser_input_digests(directory if directory is not None else root / 'events'))


def expected_files(info):
    files = ['docs/' + fingerprint(key) + '.json' for key in info['document_hashes']]
    files.extend(['events.csv', 'pages.csv', 'gap_report.jsonl', 'gap_summary.json'])
    if info['stage'] == 'effective':
        files.append('merge_report.json')
    return files


def published_summary(root, info):
    stage = info['stage']
    failed = failures(root)
    reviewed = manual_pages(root, stage)
    if (info.get('gap_summary_version') != VERSION or
            info.get('delivery_revision') != revision(root, failed, stage=stage, reviewed=reviewed)):
        return summarize(read_documents(root, stage, info), failed, reviewed=reviewed)
    folder = generation(root, stage, info)
    path = folder / 'gap_summary.json'
    checks = receipt_files(folder, info, expected_files(info))
    if checks[path.name] != file_digest(path):
        raise ValueError('Checksum gap_summary non valido')
    data = load_json(str(path))
    if (data.get('generation'), data.get('stage'), data.get('schema_version')) != (
            info['generation'], stage, VERSION):
        raise ValueError('Riepilogo non coerente con la generazione')
    return data


def write_summary(root, out, info, docs, report):
    current_operation().phase(f"{info['stage']} | classificazione lacune")
    parsed = None
    if info['stage'] == 'effective':
        source = manifest(root, 'parsed')
        if source['generation'] != info['parsed_generation']:
            raise ValueError('Parsed cambiato durante il merge')
        parsed = published_summary(root, source)
    failed = failures(root)
    reviewed = manual_pages(root, info['stage'])
    if revision(root, failed, stage=info['stage'], reviewed=reviewed) != info['delivery_revision']:
        raise ValueError('Inventario errori o revisioni manuali cambiato durante la pubblicazione')
    summary = summarize(track_progress(docs, total=len(docs), stage='Riepilogo lacune'),
                        failed, reviewed=reviewed)
    write_json(str(out/'gap_summary.json'), payload(info, summary, report, parsed))


def _publish(root, stage, documents, metadata, report=None, *, reuse=None):
    metadata = dict(metadata, gap_summary_version=VERSION, delivery_revision=revision(root, stage=stage))
    docs = sorted(documents, key=lambda d: d['document_id'])
    reuse = reuse or {}
    hashes = {}
    for doc in track_progress(docs, total=len(docs), stage=f'{stage} | validazione e hash documenti'):
        key = doc['document_id']
        if key in hashes:
            raise ValueError('Duplicate document identity')
        if key in reuse:
            hashes[key] = reuse[key]
        else:
            validate_document(doc)
            hashes[key] = fingerprint(doc)
    ident = generation_identity([stage, hashes, metadata, report])
    base = root / stage
    reused = 0
    info = {'schema_version':1,'stage':stage,'generation':ident,
            'document_hashes':hashes,**metadata,'publication_protocol':PROTOCOL}
    expected = expected_files(info)
    if report is not None and 'merge_report.json' not in expected:
        expected.append('merge_report.json')

    def build(out):
        nonlocal reused
        # Read the previous pointer under the stage writer lease.
        previous = manifest(root, stage) if (base/'run_manifest.json').exists() else None
        previous_folder, checksums = None, {}
        if previous and previous.get('publication_protocol') == PROTOCOL:
            previous_folder = generation(root, stage, previous)
            checksums = receipt_files(previous_folder, previous, expected_files(previous))
        if reuse and (not previous_folder or any(previous['document_hashes'].get(k) != h
                                                for k, h in reuse.items())):
            raise ValueError('Previous generation changed during incremental merge')
        (out/'docs').mkdir(parents=True, exist_ok=True)
        events, pages, gaps = [], [], []
        copied = {}
        for doc in track_progress(docs, total=len(docs), stage=f'{stage} | scrittura documenti'):
            key = doc['document_id']
            name = fingerprint(key)+'.json'
            path = out/'docs'/name
            relative = 'docs/' + name
            if previous_folder and previous['document_hashes'].get(key) == hashes[key]:
                # Copy immutable bytes; the destination is checked against the
                # source receipt during the normal final checksum pass.
                copyfile(previous_folder / relative, path)
                copied[relative] = checksums[relative]
                reused += 1
            elif stage == 'effective':
                # Encode once per document. Streaming indented JSON incurs millions
                # of small writes on large lots. Identity uses the canonical object.
                with atomic_output(path, encoding='utf-8') as stream:
                    stream.write(json.dumps(doc, ensure_ascii=False, separators=(',', ':')))
            else:
                write_json(str(path),doc)
            for page in doc['pages']:
                events.extend(e['value'] for e in page['entities']
                              if e['type']=='event' and event_pairing_status(e)=='READY')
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
        write_summary(root, out, info, docs, report)
        if report is not None:
            write_json(str(out/'merge_report.json'),report)
        return copied
    if publish_generation(root, stage, info, expected, build):
        reused = len(docs)
    from core.explorer.index_store import publish_index
    publish_index(root, info, docs, report)
    current_operation().finish(details=f"documenti={len(docs)} | riusati={reused} | nuovi={len(docs)-reused} | output={base / 'run_manifest.json'}")
    return info


def publish(root, stage, documents, metadata, report=None, *, reuse=None):
    with progress_operation(f'{stage} | pubblicazione generazione'):
        result = _publish(root, stage, documents, metadata, report, reuse=reuse)
        return result
