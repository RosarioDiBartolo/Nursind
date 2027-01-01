"""Bind approved visual or native evidence to exact parser targets."""
from collections import Counter, defaultdict
from datetime import date, timedelta
import hashlib
import re

from core.integration.revision_engine import OPERATION
from core.integration.revision_values import validate_changes
from core.pipeline.fingerprints import fingerprint
from core.workspace.coverage_assessment_shadow import _ready_occurrences
from core.workspace.documentary_additions import sealed, verify
from core.workspace.saved_coverage import _calendar_prefix

SCHEMA = 'nursind.documentary_correction.v1'
NATIVE = 'nursind.native_continuation_dates.v1'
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


def _check_anchor(entity, layout, revision, line, indices):
    anchor = entity['anchor']
    require(anchor.get('method') == 'tokens' and anchor['layout_revision'] == revision
            and anchor['word_indices'] == indices and anchor['line_ids'] == [line[0]['line_id']]
            and len(anchor['boxes']) == len(indices), 'native_anchor')
    words = {w['word_index']: w for w in line}
    for k, box in zip(indices, anchor['boxes']):
        w = words[k]
        expected = [w[axis] / layout[dimension] for axis, dimension in
                    (('x0', 'width'), ('y0', 'height'), ('x1', 'width'), ('y1', 'height'))]
        require(len(box) == 4 and all(abs(x-y) <= 1e-8 for x, y in zip(box, expected)),
                'native_box')


def _continuation(change, entities, context, lines, index, physical, origin):
    """Prove the old first-hour-as-day error, keeping the original clock and direction."""
    ident = change['target']
    target = entities[ident]
    before, after = change['before'], change['after']
    require(change['action'] == 'date' and len(change['words']) == 1
            and not target.get('attribute_provenance') and not target.get('excluded')
            and before[1:] == after[1:] and before[0][:7] == after[0][:7]
            and after[2] not in ('00:00', '24:00'), 'native_date_only')
    k, = change['words']
    i = index[k]
    require(0 < i < len(lines)-1, 'native_neighbors')
    prior, current, following = lines[i-1:i+2]
    hour = re.match(r'[EU]\s*(\d{2})', current[0]['text'], re.I)
    require(hour and hour[1] == before[0][-2:] and not _calendar_prefix(current, context['period'])
            and target['value']['source_line_id'] == current[0]['line_id']
            and int(target['value']['source_page_no']) == int(context['page']['page_no']),
            'native_continuation')
    previous = _calendar_prefix(prior, context['period'])
    following_day = _calendar_prefix(following, context['period'])
    require(previous and following_day and previous[0].isoformat() == after[0]
            and previous[0] + timedelta(days=1) == following_day[0], 'native_calendar')
    prev = [w['word_index'] for w in prior[:previous[1]]]
    nxt = [w['word_index'] for w in following[:following_day[1]]]
    days = [e for e in entities.values() if e['type'] == 'date' and e['value']['date'] == after[0]]
    require(len(days) == 1 and days[0]['value']['line_id'] == prior[0]['line_id']
            and not days[0]['value']['weekday_mismatch'], 'native_day')
    day, = days
    row = entities[day['parent_id']]
    layout = context['spatial_context']
    revision = fingerprint(layout)
    require(row['type'] == 'daily_row' and row['anchor']['layout_revision'] == revision
            and set(row['anchor']['word_indices']) == {w['word_index'] for w in prior},
            'native_daily_row')
    for entity in (target, row, day):
        source = entity['provenance']
        require(source['origin'] == 'parser' and source['parser_version'] == origin['parser_version']
                and source['parser_run_id'] == origin['run_id']
                and source['code_fingerprint'] == origin['code_fingerprint'], 'native_origin')
    _check_anchor(target, layout, revision, current, [k])
    _check_anchor(day, layout, revision, prior, prev)
    expected = fingerprint(target)
    proof = fingerprint([*physical, ident, expected, before, after, revision, prev, k, nxt])
    return dict(target_id=ident, expected_entity=expected, row_id=row['id'], old=list(before),
                literal=[after[0], after[2], after[1]], word=k, previous=prev, following=nxt,
                proof=fingerprint([proof, row['id'], fingerprint(row), fingerprint(day)]))


def native_bundle(lot, page, changes, origin, guard):
    """Use only the complete month's reconciled native proposals, never a visual attestation."""
    context = page['integration_context']
    ref = page['page_ref']
    record = page['page_record']
    digest, number = record['source_digest'], int(record['page_no'])
    grouped = defaultdict(list)
    for word in context['spatial_context']['words']:
        grouped[word['line_id']].append(word)
    lines = [sorted(line, key=lambda w: w['x0']) for line in grouped.values()]
    lines.sort(key=lambda line: min(w['y0'] for w in line))
    index = {w['word_index']: i for i, line in enumerate(lines) for w in line}
    entities = {e['id']: e for e in page['entities']}
    physical = [f'{digest}-{number}', lot, ref]
    actions = [_continuation(c, entities, context, lines, index, physical, origin) for c in changes]
    inventory = _ready_occurrences(page)
    for action in actions:
        inventory[action['target_id']] = action['literal']
    return sealed(dict(schema=NATIVE, lot=lot, ref=ref, source_digest=digest, page=number,
                       multipage=True, sources_sha=fingerprint([]), before_sha=fingerprint(page),
                       guard=guard, actions=actions,
                       printed=[dict(literal=list(stamp)) for stamp in inventory.values()]))


def native_revisions(bundle, view):
    for action in bundle['actions']:
        changes = validate_changes(dict(date=action['literal'][0], row_id=action['row_id']))
        item = dict(operation=OPERATION, source_origin='documentary_verified', workspace_after_ai=True,
                    page_ref=bundle['ref'], revision=view['revision'], source_digest=bundle['source_digest'],
                    action='UPDATE', changes=changes, target_id=action['target_id'],
                    expected_entity=action['expected_entity'], reason='Native calendar continuation',
                    receipt_sha=bundle['digest'], correction_schema=NATIVE, native_anchor=action)
        yield dict(item, revision_id=fingerprint(item))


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
        elif item['correction_schema'] == NATIVE:
            target = new[ident]
            require(ready[ident] == tuple(item['native_anchor']['literal'])
                    and target['anchor'] == old[ident]['anchor'] and target['base_value'] == old[ident]['value']
                    and target['parent_id'] == target['value']['daily_row_id'] == item['changes']['row_id'],
                    'native_replay')
        else:
            require(ready[ident] == tuple(item['pdf_anchor']['literal']), 'new_value')
    return page
