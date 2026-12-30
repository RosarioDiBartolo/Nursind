"""Bind a separately approved register inventory to the original PDF and parser targets."""
from collections import Counter
from datetime import date
import hashlib
import re

from core.integration.revision_engine import OPERATION
from core.integration.revision_values import validate_changes
from core.pipeline.fingerprints import fingerprint
from core.workspace.coverage_assessment_shadow import _ready_occurrences
from core.workspace.documentary_additions import verify

SCHEMA = 'nursind.documentary_correction.v1'
ORIGIN = 'documentary_correction'


def require(test, reason):
    if not test:
        raise ValueError('documentary_correction_' + reason)


def render_sha(data, number):
    import pymupdf
    with pymupdf.open(stream=data, filetype='pdf') as pdf:
        require(type(number) is int and 1 <= number <= len(pdf), 'page')
        pix = pdf[number - 1].get_pixmap(matrix=pymupdf.Matrix(2, 2), alpha=False)
        return hashlib.sha256(pix.tobytes('png')).hexdigest()


def check_receipt(bundle, approved, pdf, evidence):
    verify(bundle)
    require(bundle['schema'] == SCHEMA and approved == bundle['digest'], 'approval')
    require(hashlib.sha256(evidence.read_bytes()).hexdigest() == bundle['report_sha256'], 'visual_artifact')
    data = pdf.read_bytes()
    require(hashlib.sha256(data).hexdigest() == bundle['source_digest'], 'pdf')
    require(render_sha(data, bundle['page']) == bundle['render_sha256'], 'render')
    require(bundle['scope'] == 'all_calendar_rows_and_printed_punches'
            and bundle['visual_verified'] is True and bundle['unresolved'] == []
            and re.fullmatch('[a-f0-9]{64}', bundle['report_sha256']), 'visual_scope')
    require(0 <= len(bundle['actions']) <= 32 and 0 < len(bundle['printed']) <= 512, 'size')
    boxes = []
    for item in bundle['printed']:
        day, time, direction = item['literal']
        date.fromisoformat(day)
        require(re.fullmatch(r'(?:[01]\d|2[0-3]):[0-5]\d|24:00', time)
                and direction in ('E', 'U'), 'literal')
        box = item['bbox']
        require(len(box) == 4 and all(type(v) in (float, int) for v in box)
                and 0 <= box[0] < box[2] <= 1 and 0 <= box[1] < box[3] <= 1, 'bbox')
        for other in boxes:
            require(box[2] <= other[0] or other[2] <= box[0]
                    or box[3] <= other[1] or other[3] <= box[1], 'position_collision')
        boxes.append(box)


def revisions(bundle, page, view):
    """Build only date/time changes or suppression of a proved parser copy."""
    digest = bundle['source_digest']
    ref = bundle['ref']
    require(page['page_ref'] == ref and int(page['page_record']['page_no']) == bundle['page']
            and view['page']['source_digest'] == digest and not view['page'].get('source_mismatch')
            and fingerprint(page) == bundle['before_sha'], 'stale_page')
    inventory = _ready_occurrences(page)
    entities = {e['id']: e for e in page['entities'] if e['type'] == 'event'}
    require(set(inventory) == set(entities), 'unresolved_before')
    counts = Counter(inventory.values())
    for literal, total in Counter(tuple(i['literal']) for i in bundle['printed']).items():
        require(total == 1 or counts[literal] == total, 'protected_repetition')
    require(bundle['actions'], 'empty_actions')
    targets = {a['target_id'] for a in bundle['actions']}
    require(len(targets) == len(bundle['actions']), 'target_collision')
    positions = set()
    for action in bundle['actions']:
        ident = action['target_id']
        require(ident in entities, 'missing_target')
        target = entities[ident]
        old = inventory[ident]
        index = action['position']
        require(type(index) is int and 0 <= index < len(bundle['printed'])
                and index not in positions, 'position')
        positions.add(index)
        anchor = bundle['printed'][index]
        literal = tuple(anchor['literal'])
        require(target['provenance']['origin'] == 'parser' and not target.get('attribute_provenance')
                and fingerprint(target) == action['expected_entity'] and list(old) == action['old']
                and 0 < len(action['reason'].strip()) <= 2000, 'target')
        boxes = target['anchor'].get('boxes', [])
        left, top, right, bottom = anchor['bbox']
        require(boxes and all(left <= (x0 + x1) / 2 <= right
                              and top <= (y0 + y1) / 2 <= bottom
                              for x0, y0, x1, y1 in boxes), 'wrong_anchor')
        extent = (min(v[0] for v in boxes), min(v[1] for v in boxes),
                  max(v[2] for v in boxes), max(v[3] for v in boxes))
        require(all(abs(a - b) <= 0.003 for a, b in zip(extent, anchor['bbox'])), 'anchor_extent')
        keeper = action.get('keeper_id')
        require(counts[old] == 1, 'repeated_target')
        require(old != literal and old[2] == literal[2], 'unchanged_or_direction')
        if keeper is not None:
            require(bool(keeper) and keeper not in targets and inventory.get(keeper) == literal
                    and old[1:] == literal[1:] and action['proof'] == 'same_printed_occurrence'
                    and Counter(tuple(i['literal']) for i in bundle['printed'])[literal] == 1,
                    'copy_unproved')
            changes = {}
        else:
            require(action['proof'] == 'printed_date_or_time', 'proof')
            changes = {key: literal[i] for i, key in enumerate(('date', 'time')) if old[i] != literal[i]}
            validate_changes(changes)
        item = dict(operation=OPERATION, source_origin='documentary_verified',
                    workspace_after_ai=True, page_ref=ref, revision=view['revision'],
                    source_digest=digest, action='DELETE' if keeper else 'UPDATE',
                    changes=changes, target_id=ident, expected_entity=action['expected_entity'],
                    reason=action['reason'], receipt_sha=bundle['digest'],
                    correction_schema=SCHEMA, pdf_anchor=anchor, old_literal=list(old),
                    keeper_id=keeper)
        yield dict(item, revision_id=fingerprint(item))


def verify_result(bundle, prior, after, items):
    page = after['documents'][0]['pages'][0]
    active = {r['revision_id'] for r in after['report']['workspace_revisions'] if r['status'] == 'active'}
    require(active == {item['revision_id'] for item in items}, 'replay')
    require(not page.get('manual_ai_overrides'), 'manual_override')
    targets = {item['target_id'] for item in items}
    old = {e['id']: e for e in prior['entities']}
    new = {e['id']: e for e in page['entities']}
    require(old.keys() == new.keys() and all(old[k] == new[k] for k in old.keys() - targets),
            'unrelated_change')
    for key in ('gaps', 'observations', 'ai_review', 'integration_context'):
        require(prior.get(key) == page.get(key), 'evidence')
    ready = _ready_occurrences(page)
    require(Counter(ready.values()) == Counter(tuple(v['literal']) for v in bundle['printed']),
            'printed_mismatch')
    for item in items:
        ident = item['target_id']
        if item['action'] == 'DELETE':
            require(new[ident].get('excluded') and item['keeper_id'] in ready, 'exclusion')
        else:
            require(ready[ident] == tuple(item['pdf_anchor']['literal']), 'new_value')
    return page
