"""Explicit operator-retained content-addressed PDFs, not remote Drive objects."""
from pathlib import Path

from core.documents.pdf_sources import source_store
from core.drive.io_json import load_json
from core.drive.schema import IndexFile

NAME = 'retained-local-sources.json'
PREFIX = 'retained:'
SCHEMA = 'nursind.retained_local_sources.v1'


def retained_digest(item):
    revision = item.get('source_revision')
    if not isinstance(revision, str) or not revision.startswith(PREFIX):
        return None
    digest = revision[len(PREFIX):]
    if (item.get('reason') != 'retained_local_source' or len(digest) != 64
            or any(c not in '0123456789abcdef' for c in digest)):
        raise ValueError('invalid_retained_source')
    return digest


def read_retained(root, root_id):
    """Read the explicit lot-local registry; verify each entry and cached PDF."""
    path = Path(root) / 'scan' / NAME
    if not path.is_file():
        return {}
    registry = load_json(str(path))
    if registry.get('schema') != SCHEMA or registry.get('root_id') != root_id or not isinstance(registry.get('files'), dict):
        raise ValueError('invalid_retained_source_registry')
    result = {}
    store = source_store(root)
    for key, raw in registry['files'].items():
        item = IndexFile.model_validate(raw).model_dump()
        digest = retained_digest(item)
        if item['file_id'] != key or item['local'] or item['type'] != 'file' or not digest:
            raise ValueError('invalid_retained_source')
        if store.resolve(digest) is None:
            raise ValueError('retained_pdf_missing')
        result[key] = item
    return result


def include_retained(data, retained):
    """Keep approved local copies only when absent from the live census."""
    added = set(retained) - data['included'].keys() - data['filtered'].keys()
    for key in sorted(added):
        data['included'][key] = retained[key]
    if retained:
        report = data['report']
        report['retained_local_total'] = len(added)
        report['retained_local_file_ids'] = sorted(added)
        report['included_total'] = len(data['included'])
    return data
