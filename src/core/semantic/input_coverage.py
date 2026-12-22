"""Check document identity across the scan, extraction manifests and parsed pages."""
import logging
from pathlib import Path

from core.drive.io_json import load_json
from core.drive.scan.inventory import read_inventory, location
from core.pipeline.checkpoint_store import checkpoint_status
from core.drive.text_extraction_csv import find_text_extraction_csvs, read_text_extraction_rows

logger = logging.getLogger(__name__)


def verify_inputs(root, pages=None, *, check_files=True):
    directory = root / 'documents'
    inventory = read_inventory(root, strict=False)
    index = directory / 'included_documents.index.json'
    if inventory is None and not index.exists():
        return  # Standalone parser fixtures and legacy publications without inventories.
    logger.info('Parse Documents | verifica copertura Scan e Documents | %s', root)
    if inventory is None:
        raise ValueError('Scan inventory missing')
    path, lot = location(root)
    status = checkpoint_status(path, lot)
    if any(sum(counts.values()) != counts.get('completed',0) + counts.get('retired',0)
           for step,counts in status['steps'].items() if step in ('scan','scan_folder','extract_documents')):
        raise ValueError('Scan/Extract checkpoints incomplete')
    scanned = inventory['included']
    included = load_json(str(index))['files']
    excluded = directory / 'excluded_documents.index.json'
    rejected = load_json(str(excluded))['files'] if excluded.exists() else {}
    expected = {key for key, item in scanned.items() if item.get('type') != 'folder'}
    missing = expected - included.keys() - rejected.keys()
    if missing or included.keys() & rejected.keys():
        raise ValueError(f'Scan/Documents: mancanti={len(missing)}, '
                         f'conflitti={len(included.keys() & rejected.keys())}')
    rows = read_text_extraction_rows(find_text_extraction_csvs(directory), hydrate_text=False)
    paths = {row['file_id']: Path(row['doc_json']) for row in rows}
    invalid = sum(
        not (rel := (item.get('outputs') or {}).get('doc_json'))
        or paths.get(key) != Path(rel) or (check_files and not (directory / rel).is_file())
        for key, item in included.items()
    )
    if invalid or paths.keys() != included.keys() or len(paths) != len(rows):
        raise ValueError(f'Documents/CSV: documenti={len(included)}, righe={len(rows)}, '
                         f'mancanti o incoerenti={invalid}, duplicati={len(rows) - len(paths)}')
    if pages is not None:
        actual = {(page['source_file_id'], Path(page['source_doc_json'])) for page in pages}
        wanted = {(key, (directory / path).resolve()) for key, path in paths.items()}
        found = {(key, path.resolve()) for key, path in actual}
        if wanted != found:
            raise ValueError(f'CSV/Parsed: senza pagine={len(wanted - found)}, '
                             f'inattesi={len(found - wanted)}')
    logger.info('Parse Documents | copertura verificata | scan=%d, CSV=%d, esclusi=%d',
                len(expected), len(rows), len(rejected))
    return rows
