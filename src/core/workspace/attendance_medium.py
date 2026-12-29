"""Read immutable PP-OCRv6 receipts and their exclusion ledger, without running OCR."""
from copy import deepcopy
import gzip
import json
from pathlib import Path

from core.pipeline.fingerprints import file_digest, fingerprint


def archive_index(root):
    root = Path(root).resolve()
    manifest = root/'manifest.jsonl.gz'
    scope = json.loads((root/'kaggle-plan-b'/'review-exclusion-20261228.json').read_bytes())
    if scope['manifest_sha256'] != file_digest(manifest):
        raise ValueError('medium_manifest_changed')
    with gzip.open(manifest, 'rt', encoding='utf-8') as stream:
        rows = {(r['sha256'], r['physical_page']):r for r in map(json.loads, stream)}
    return root, rows, scope


def eligible(scope, digest, number):
    return scope.get('decisions', {}).get(f'{digest}-{number}', {}).get('scope') == 'eligible'


def load_receipt(index, digest, number, lot, old_layout, *, reviewed=False):
    if reviewed or not eligible(index[2], digest, number):
        raise ValueError('medium_page_protected_or_excluded')
    return _verified_receipt(index, digest, number, lot, old_layout)


def diagnostic_receipt(index, digest, number, lot, ref, old_layout):
    """Local observations only. An uncertain history is never operational clearance."""
    row = index[1].get((digest, number))
    decision = index[2]['decisions'].get(f'{digest}-{number}', {})
    if not row or row.get('blind') or decision.get('scope') not in ('eligible', 'history_uncertain'):
        raise ValueError('medium_diagnostic_excluded')
    if decision['scope'] == 'history_uncertain' and decision.get('current_ref') != ref:
        raise ValueError('medium_diagnostic_reference_changed')
    return _verified_receipt(index, digest, number, lot, old_layout)


def _verified_receipt(index, digest, number, lot, old_layout):
    root, rows, _ = index
    row = rows.get((digest, number))
    if row is None or lot not in {a['lot'] for a in row['aliases']}:
        raise ValueError('medium_source_alias_unbound')
    path = root/'pages'/digest/f'{number:05d}.json.gz'
    if path.is_symlink() or path.resolve()!=path:
        raise ValueError('medium_receipt_path_invalid')
    with gzip.open(path, 'rb') as stream:
        raw = stream.read(32*1024*1024+1)
    if len(raw)>32*1024*1024:
        raise ValueError('medium_receipt_too_large')
    receipt = json.loads(raw)
    value = dict(receipt)
    seal = value.pop('receipt_sha256')
    if (fingerprint(value)!=seal or value['schema']!='nursind.diagnostic_page_ocr.v1'
            or value['pdf_sha256']!=digest or value['physical_page']!=number
            or value['input_manifest_row_sha256']!=fingerprint(row)
            or value['producer_sha256']!=fingerprint(value['producer'])):
        raise ValueError('medium_receipt_invalid')
    binding, frame = value['binding'], value['frame']
    if binding.get('current_review_evidence'):
        raise ValueError('medium_receipt_review_protected')
    if binding['geometry']['layout_revision']!=fingerprint(old_layout):
        raise ValueError('medium_old_layout_changed')
    layout, = value['layout']['pages']
    if (layout['page_no']!=number or layout.get('rotation_ccw')!=frame['rotation_ccw']
            or [layout['width'],layout['height']]!=frame['oriented_points']
            or frame['layout_revision']!=fingerprint(old_layout)):
        raise ValueError('medium_frame_unbound')
    return deepcopy(layout), dict(receipt_sha256=seal, producer_sha256=value['producer_sha256'],
                                  original_rgb_sha256=frame['original_rgb_sha256'],
                                  previous_layout=fingerprint(old_layout), layout=fingerprint(layout))
