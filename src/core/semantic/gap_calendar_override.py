"""Independent AI calendar witnesses on the same physical page (v7)."""
from collections import defaultdict
from dataclasses import asdict
from datetime import date

from core.integration.ai_review_matching import strong_overlap
from core.integration.observation_matching import refine_position
from core.integration.spatial_reconciliation import PDF
from core.semantic.anchors import Anchors
from core.semantic.gap_association import observed, physical_lines
from core.semantic.gap_evidence import direction_inferred
from core.semantic.gap_rows import _clocks, _direction, _alias, _box

METHOD = 'ai_spatial_calendar_override'
ROW = 'ai_calendar_row_override'
PERIOD = 'ai_calendar_multi_period'


def _mismatch(gap, target, row):
    e = target.get('evidence') or {}
    return (row.get('weekday_mismatch') or e.get('weekday_mismatch')
            or e.get('reason') == 'error_day_weekday_mismatch'
            or gap.get('reason') == 'error_day_weekday_mismatch')


def _days(target, row):
    evidence = target.get('evidence') or {}
    try:
        days = {int(d) for d in (target.get('day'), evidence.get('day'), row.get('day'))
                if d not in (None, '', 0, '0', '00')}
        return days if all(1 <= d <= 31 for d in days) else None
    except (ValueError, TypeError):
        return None


class Positions:
    """Compare only boxes in the same current upright layout revision."""
    def __init__(self, page, events):
        self.rows = page['integration_context'].get('row_dates', {})
        self.layout = page['integration_context'].get('spatial_context') or {}
        self.anchors = Anchors(self.layout)
        self.revision = self.anchors.geom['layout_revision']
        if self.revision != (page.get('geometry') or {}).get('layout_revision'):
            self.revision = None
        self.events = {}
        if not self.revision:
            return
        for entity, _ in events:
            boxes = self.boxes(entity.get('anchor') or {})
            for evidence in [entity.get('ai_evidence') or {}, *entity.get('ai_confirmations', ())]:
                bbox = evidence.get('reported_bbox')
                if not _box([bbox]):
                    continue
                refined = refine_position({'spatial_anchor': {'coordinate_space': PDF, 'boxes': [bbox]}},
                                          self.layout, anchors=self.anchors, include_tokens=False)
                if refined:
                    boxes.extend(self.boxes(refined))
            self.events[entity['id']] = boxes

    def boxes(self, anchor):
        if not self.revision or anchor.get('layout_revision') != self.revision:
            return []
        return [b for b in anchor.get('boxes', ()) if _box([b])
                and b[3] - b[1] <= .04 and b[2] - b[0] <= .35]

    def gap_boxes(self, gap, target):
        boxes = self.boxes(gap.get('anchor') or {})
        if boxes or not self.revision:
            return boxes
        evidence = dict(target.get('evidence') or {})
        evidence.setdefault('line_id', target.get('line'))
        return self.boxes(asdict(self.anchors.locate(evidence)))

    def relation(self, boxes, ident):
        other = self.events.get(ident, ())
        if not boxes or not other:
            return None
        return any(strong_overlap(a, b) for a in boxes for b in other)


def _candidate(gap, target, row, events, positions):
    """The erroneous parser date is not a matching constraint."""
    evidence = target.get('evidence') or {}
    if evidence.get('alternatives') or evidence.get('reason') == 'engine_conflict':
        return None
    clocks = _clocks(target)
    if not clocks or len(clocks) != 1:
        return None
    direction = _direction(target, clocks)
    days = _days(target, row)
    if direction is False or days is None or len(days) > 1:
        return None
    line = target.get('line')
    boxes = positions.gap_boxes(gap, target)
    candidates, spatial = [], []
    for entity, attrs in events:
        if attrs['time'] != clocks[0] or (direction and attrs['direction'] != direction):
            continue
        if days and int(attrs['date'][-2:]) not in days:
            continue
        lines = physical_lines(entity)
        relation = positions.relation(boxes, entity['id'])
        if relation is False or (line and lines and line not in lines):
            continue
        candidates.append((entity, attrs))
        if relation is True:
            spatial.append((entity, attrs))
    if spatial:
        candidates = spatial
    if len(candidates) != 1:
        return None
    entity, attrs = candidates[0]
    # Without a token match require physical line identity or independent day
    # and direction; a bare clock alone is not a documentary identity.
    explicit_conflict = (gap.get('reason') == 'error_day_weekday_mismatch'
                         or evidence.get('reason') == 'error_day_weekday_mismatch'
                         or evidence.get('weekday_mismatch'))
    if not spatial and not (line and line in physical_lines(entity)):
        if not (explicit_conflict and days and direction):
            return None
        # A page-wide calendar error alone is not evidence that a specific
        # occurrence belongs to this row. Require the candidate's own signal.
        if any(other != line and _days({}, candidate_row) == days
               for other, candidate_row in positions.rows.items()):
            return None
    return entity, attrs, bool(spatial)


def calendar_override_proofs(page, events, accepted, live, proofs, methods):
    """Cover conflicting punches, then propagate their dates only to their own rows."""
    if not accepted or (page.get('ai_review') or {}).get('status') != 'ok':
        return {}
    if page['quality'].get('state_conflict') or any(r['status'] == 'conflicting'
                                                   for r in page.get('entity_revisions', ())):
        return {}
    view = page['integration_context']
    targets, rows = view['targets'], view.get('row_dates', {})
    pending = [(g, targets.get(g.get('integration_target')) or {}) for g in page['gaps']
               if g['reviewable'] and g['status'] in ('OPEN', 'COVERED', 'RESOLVED')]
    if not any(g['type'] == 'unresolved_period' or _mismatch(g, t, rows.get(t.get('line')) or {})
               for g, t in pending):
        return {}
    positions = Positions(page, events)
    claims = defaultdict(list)
    by_line = defaultdict(dict)
    audit = {}
    for gap, target in pending:
        if gap['type'] != 'unresolved_event':
            continue
        key, line = gap['gap_id'], target.get('line')
        if proofs.get(key):
            for ident in proofs[key]:
                claims[ident].append((gap, target, None))
            continue
        row = rows.get(line) or {}
        if not _mismatch(gap, target, row):
            continue
        found = _candidate(gap, target, row, events, positions)
        if found:
            entity, attrs, spatial = found
            claims[entity['id']].append((gap, target, (attrs, spatial)))

    for ident, items in claims.items():
        entity = live.get(ident)
        if ident not in accepted or not entity or direction_inferred(entity):
            continue
        new = [i for i in items if i[2] is not None]
        if not new:
            continue
        lines = {t.get('line') for _, t, _ in items}
        attrs = new[0][2][0]
        if not observed(entity, attrs):
            continue
        if len(items) > 1 and (len(lines) != 1 or None in lines or not
                               _alias([(g, t) for g, t, _ in items], attrs['time'])):
            continue
        for gap, target, (_, spatial) in new:
            key, line = gap['gap_id'], target.get('line')
            proofs[key], methods[key] = [ident], METHOD if spatial else 'ai_calendar_semantic_override'
            audit[key] = dict(line=line, effective_date=attrs['date'],
                              original_date=(rows.get(line) or {}).get('date'),
                              witnesses=[ident], spatial=spatial)
            if line:
                by_line[line][ident] = attrs['date']

    # Other final physical or already established row witnesses must agree.
    for entity, attrs in events:
        for line in physical_lines(entity):
            if line in by_line:
                by_line[line][entity['id']] = attrs['date']
    attrs_by_id = {e['id']: a for e, a in events}
    for gap, target in pending:
        line = target.get('line')
        if line in by_line and gap['type'] == 'unresolved_event':
            for ident in proofs.get(gap['gap_id'], ()):
                if ident in attrs_by_id:
                    by_line[line][ident] = attrs_by_id[ident]['date']
    for entity in live.values():
        if entity['type'] != 'date':
            continue
        parent = live.get(entity.get('parent_id'), {})
        line = entity['value'].get('line_id') or parent.get('value', {}).get('line')
        if line in by_line:
            by_line[line][entity['id']] = entity['value'].get('date')

    for gap, target in pending:
        key, line = gap['gap_id'], target.get('line')
        row = rows.get(line) or {}
        evidence = target.get('evidence') or {}
        if gap['type'] != 'unresolved_date' or proofs.get(key) or line not in by_line:
            continue
        if evidence.get('alternatives') or evidence.get('reason') == 'engine_conflict':
            continue
        values = set(by_line[line].values())
        if len(values) != 1 or None in values:
            continue
        full = next(iter(values))
        days = _days(target, row)
        if days is None or (days and days != {date.fromisoformat(full).day}):
            continue
        if not _mismatch(gap, target, row) and any(
                d and d != full for d in (row.get('date'), evidence.get('date'))):
            continue
        ids = sorted(i for i in by_line[line] if i in accepted
                     and live[i]['type'] == 'event'
                     and observed(live[i], dict(date=full)))
        if not ids:
            continue
        proofs[key], methods[key] = ids, ROW
        audit[key] = dict(line=line, effective_date=full, witnesses=ids)

    # A missing page header is covered only when all document row dates are
    # accounted for and multiple months are independently witnessed.
    full_dates = {a['date'] for e, a in events if e['id'] in accepted and observed(e, a)}
    months = {d[:7] for d in full_dates}
    explicit = {o.get('value') for o in (page.get('ai_review') or {}).get('observations', ())
                if o.get('type') == 'period'}
    row_proofs = defaultdict(set)
    for gap, target in pending:
        if target.get('line') and gap['type'] in ('unresolved_date', 'unresolved_event'):
            for ident in proofs.get(gap['gap_id'], ()):
                if ident in attrs_by_id:
                    row_proofs[target['line']].add(attrs_by_id[ident]['date'])
    if len(months) >= 2 and explicit <= months and all(a['date'][:7] in months for _, a in events):
        known = all(len(row_proofs[line]) == 1 if row.get('weekday_mismatch') or not row.get('date')
                    else row['date'][:7] in months and
                    (not row_proofs[line] or row_proofs[line] == {row['date']})
                    for line, row in rows.items())
        known = known and bool(rows or row_proofs) and all(len(v) == 1 for v in row_proofs.values())
        unresolved = any(g['type'] in ('unresolved_date', 'unresolved_event') and
                         not proofs.get(g['gap_id']) for g, _ in pending)
        if known and not unresolved:
            for gap, target in pending:
                key = gap['gap_id']
                if (gap['type'] == 'unresolved_period' and not proofs.get(key)
                        and not gap.get('depends_on') and not target.get('evidence')):
                    ids = sorted(e['id'] for e, a in events if e['id'] in accepted and observed(e, a))
                    proofs[key], methods[key] = ids, PERIOD
                    audit[key] = dict(periods=sorted(months), witnesses=ids)
    return audit
