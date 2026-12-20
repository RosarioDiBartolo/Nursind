"""Bind canonical parsed generations to their original parser publication.

The small source receipt preserves exact provenance without retaining the
parser's temporary CSV/evidence publication. Existing generations can be
adopted without changing their identity or invalidating integrations.
"""
import json
from hashlib import sha256

from core.drive.io_json import load_json, write_json
from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation
from core.pipeline.task_store import run_lease
from core.semantic.generation_storage import PROTOCOL, generation_identity, verify_generation
from core.semantic.publication import generation, manifest, expected_files, parser_input_digests


class StaleParsed(ValueError):
    """The last parsed publication cannot be used as current."""


def parser_lock(root):
    return root / 'parsed/.parser-writer.lock'


def pending_path(root):
    return root / 'parsed/.parse-pending.json'


def parser_work(root):
    return root / 'parsed/.parser-work'


def source_receipt(root, info):
    # generation() validates the identifier before it becomes part of a path.
    generation(root, 'parsed', info)
    return root / 'parsed/sources' / (info['generation'] + '.json')


def _source_record(root, info):
    path = source_receipt(root, info)
    if not path.is_file():
        return None
    record = load_json(str(path))
    digests = record['file_digests']
    raw = record['manifest_text']
    if (record['generation'] != info['generation'] or
            fingerprint(digests) != info['parser_revision'] or
            set(digests) != {'events.csv', 'pages.csv', 'page_evidence.jsonl', 'run_manifest.json'} or
            any(not digests[name] for name in ('events.csv', 'pages.csv', 'page_evidence.jsonl')) or
            (sha256(raw.encode('utf-8')).hexdigest() if raw is not None else None)
            != digests['run_manifest.json']):
        raise ValueError('Invalid parsed source receipt')
    return record


def seal_source(root, info, directory):
    digests = parser_input_digests(directory)
    source = directory / 'run_manifest.json'
    raw = source.read_bytes().decode('utf-8') if source.is_file() else None
    if (fingerprint(digests) != info['parser_revision'] or
            any(not digests[name] for name in ('events.csv', 'pages.csv', 'page_evidence.jsonl')) or
            (sha256(raw.encode('utf-8')).hexdigest() if raw is not None else None)
            != digests['run_manifest.json']):
        raise StaleParsed('Parser publication changed or is incomplete; cannot seal Parsed Documents')
    if raw is not None:
        json.loads(raw.encode('utf-8'))
    path = source_receipt(root, info)
    record = dict(generation=info['generation'], file_digests=digests, manifest_text=raw)
    if path.is_file():
        if load_json(str(path)) != record:
            raise ValueError('Existing parsed source receipt differs')
    else:
        write_json(str(path), record)


def current_parsed(root):
    if pending_path(root).exists():
        raise StaleParsed('Parsed Documents publication pending: recover or rerun Parse Documents')
    info = manifest(root, 'parsed')
    if info.get('storage') == 'sqlite':
        from core.drive.scan.inventory import location
        from core.workspace.parsed import checked_manifest
        from core.workspace.store import Workspace
        path, lot = location(root)
        with Workspace(path).transaction() as db:
            stored = checked_manifest(root, db, lot, info)
            if info != stored:
                raise ValueError('Invalid Parsed pointer')
            return stored
    if _source_record(root, info) is None:
        # One-time adoption path for already migrated lots. Until adoption,
        # missing or changed legacy inputs must still be rejected.
        if info['parser_revision'] != fingerprint(parser_input_digests(root / 'events')):
            raise StaleParsed('Parsed Documents is stale: run Parse Documents')
    return info


def parser_manifest(root, info):
    if info.get('storage') == 'sqlite':
        return info['parser']
    record = _source_record(root, info)
    if record is not None:
        raw = record['manifest_text']
        return json.loads(raw.encode('utf-8')) if raw is not None else None
    path = root / 'events/run_manifest.json'
    return load_json(str(path)) if path.is_file() else None


def verify_parsed(root, info):
    if info.get('storage') == 'sqlite':
        from core.workspace.parsed import read_sqlite
        for _ in read_sqlite(root, info):
            pass
        return
    if info.get('publication_protocol') != PROTOCOL:
        raise ValueError('Parsed generation has no current completion receipt; recover publication before adoption')
    metadata = {k: v for k, v in info.items() if k not in
                {'schema_version', 'stage', 'generation', 'document_hashes', 'publication_protocol'}}
    if generation_identity(['parsed', info['document_hashes'], metadata, None]) != info['generation']:
        raise ValueError('Corrupt parsed generation manifest')
    verify_generation(generation(root, 'parsed', info), info, expected_files(info))


def adopt_existing(root):
    """Verify a migrated generation, preserve its provenance, never delete data."""
    with progress_operation(f'Adopt Parsed Documents | {root}') as progress:
        progress.phase('Adopt Parsed Documents | acquisizione lock')
        with run_lease(parser_lock(root)):
            info = current_parsed(root)
            progress.phase('Adopt Parsed Documents | verifica integrità generazione')
            verify_parsed(root, info)
            if info.get('storage') == 'sqlite':
                progress.finish(details=f"SQLite | documenti={len(info['document_hashes'])}")
                return info
            if _source_record(root, info) is None:
                progress.phase('Adopt Parsed Documents | verifica e registrazione sorgente')
                with run_lease(root / 'events/.event-writer.lock'):
                    seal_source(root, info, root / 'events')
            progress.finish(details=f"documenti={len(info['document_hashes'])} | generazione invariata={info['generation']} | output={source_receipt(root, info)}")
            return info
