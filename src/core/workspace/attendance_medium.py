"""Validate PP-OCRv6 receipts and compare bound parser readings without running OCR."""
from collections import Counter
from copy import deepcopy
from datetime import date, timedelta
import gzip
import json
from pathlib import Path
import re

from core.events.extraction.saved_frame import valid_frame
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
    root, rows, scope = index
    if reviewed or not eligible(scope, digest, number):
        raise ValueError('medium_page_protected_or_excluded')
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


def _reading_cells(layout, events, page):
    """Use only the source line's own word offsets, never another layout's indices."""
    evidence = page['_evidence']
    if (evidence['layout_revision'] != fingerprint(layout)
            or page['page_no'] != layout['page_no']
            or len(events) != page['events_extracted']):
        raise ValueError('reading_changed')
    lines = {line['line_id']: line['word_indices'] for line in layout['lines']}
    words = {w['word_index']: w for w in layout['words']}
    dates = {(r['line_id'], r['date']) for r in evidence['row_dates']
             if r['date'] and not r['weekday_mismatch']}
    if len(lines) != len(layout['lines']):
        raise ValueError('duplicate_source_line')
    if len(events) != len(evidence['event_row_links']):
        raise ValueError('incomplete_event_links')
    cells = {}
    seen = set()
    for e in events:
        line, ref = e['source_line_id'], e['source_event_ref']
        slot = re.fullmatch(r'w(\d+)(?:-(\d+))?', ref.rpartition(':')[2])
        if (not slot or line not in lines or ref in cells or e['event_id'] in seen
                or e['source_page_no'] != layout['page_no'] or e['event_kind'] not in ('E', 'U')
                or e['event_id'] not in evidence['event_row_links']
                or not ref.endswith(f"#p{layout['page_no']}:line={line}:{slot[0]}")):
            raise ValueError('unbound_event')
        start, end = int(slot[1]), int(slot[2] or slot[1])
        if not 0 <= start <= end < len(lines[line]):
            raise ValueError('unbound_word')
        ws = [words[k] for k in lines[line][start:end + 1]]
        box = (min(w['x0'] for w in ws), min(w['y0'] for w in ws),
               max(w['x1'] for w in ws), max(w['y1'] for w in ws))
        day = date.fromisoformat(e['event_ts'][:10])
        if e['event_time_hhmm'] == '24:00':
            day -= timedelta(days=1)
        key = (day.isoformat(), e['event_kind'], e['event_time_hhmm'])
        if e['event_ts'][11:16] != ('00:00' if key[2] == '24:00' else key[2]):
            raise ValueError('inconsistent_clock')
        link = evidence['event_row_links'][e['event_id']]['line_id']
        dated = (link, key[0]) in dates and page['year_month_source'] in (
            'text', 'header', 'monthly_title', 'movement_dates', 'workflow_header',
            'ocr_title_calendar')
        cells[ref] = (key, box, dated)
        seen.add(e['event_id'])
    return cells


def _overlap(a, b):
    # A thin overlap between neighbouring rows does not identify a shared cell.
    return all(min(a[j], b[j]) - max(a[i], b[i]) >= .5 * min(a[j] - a[i], b[j] - b[i])
               for i, j in ((0, 2), (1, 3)))


def compare_ocr_readings(previous, medium, proof):
    """Compare bound (layout, events, page) tuples with the verified receipt proof.

    All refs in additions, held and shared keys belong to the previous reading.
    Shared values and conflicts are Medium refs. Never apply or promote a source
    from this diagnostic. Keep both versions of a conflicting cell for review.
    """
    old, new = previous[0], medium[0]
    digest = previous[2]['_evidence']['source_digest']
    if (not digest or digest != medium[2]['_evidence']['source_digest']
            or proof['previous_layout'] == proof['layout']
            or proof['previous_layout'] != fingerprint(old) or proof['layout'] != fingerprint(new)
            or old['page_no'] != new['page_no'] or old.get('rotation_ccw', 0) not in (0, 90, 180, 270)
            or old.get('rotation_ccw', 0) != new.get('rotation_ccw', 0)
            or any(abs(old[k] - new[k]) >= .001 for k in ('width', 'height'))):
        raise ValueError('incompatible_ocr_frames')
    if not valid_frame(old) or not valid_frame(new):
        raise ValueError('invalid_ocr_geometry')
    a, b = _reading_cells(*previous), _reading_cells(*medium)
    overlaps = {r: [s for s, (_, other, _) in b.items() if _overlap(box, other)]
                for r, (_, box, _) in a.items()}
    use = Counter(s for refs in overlaps.values() for s in refs)
    shared = {}
    for r, (literal, box, dated) in a.items():
        neighbors = overlaps[r]
        if (len(neighbors) == 1 and use[neighbors[0]] == 1
                and b[neighbors[0]][0] == literal and dated and b[neighbors[0]][2]):
            shared[r] = neighbors[0]
    paired = set(shared.values())
    held, additions = {}, []
    for r, (literal, box, dated) in a.items():
        if r in shared:
            continue
        if overlaps[r]:
            held[r] = 'conflicting_cell'
        elif not dated:
            held[r] = 'unproven_date'
        elif any(k == literal and s not in paired for s, (k, _, _) in b.items()):
            held[r] = 'unpaired_repeat'
        elif any(s != r and _overlap(box, other) for s, (_, other, _) in a.items()):
            held[r] = 'ambiguous_source'
        else:
            additions.append(r)
    return dict(status='DIAGNOSTIC_ONLY', previous_layout=proof['previous_layout'],
                layout=proof['layout'], shared=shared, additions=additions, held=held,
                conflicts=sorted({s for r in held for s in overlaps[r]}))
