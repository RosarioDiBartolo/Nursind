"""Page-local row reconciliation. All witnesses refer to existing READY events.

A row is solved as a set of documented clock occurrences, not as independent
gap guesses. Spatial evidence restricts candidates but never creates a punch.
"""
from collections import defaultdict
from datetime import date, datetime
import math
import re

from core.integration.observation_matching import refine_position
from core.integration.spatial_reconciliation import PDF
from core.parsing import calendar_dow
from core.semantic.anchors import Anchors, item_box, normalize_box
from core.semantic.gap_association import physical_lines
from core.semantic.gap_diagnostics import CLOCK
from core.semantic.gap_evidence import direction_inferred

KINDS = {'movement_record', 'punch_candidate'}
DATE_TEXT = re.compile(r'\b\d{1,2}/\d{1,2}/\d{4}\b')
DATE_ONLY = re.compile(r'\s*(?:data\s*:\s*)?(\d{1,2}/\d{1,2}/\d{4})\s*[|!]*\s*', re.I)
DIRECTION_ONLY = re.compile(r'\s*(?:[vw]erso\s*[:)]\s*)?(entrata|uscita|E|U)\s*[|!]*\s*', re.I)
DIRECTION_LABEL = re.compile(r'\b(?:[vw]erso\s*[:)]\s*)?(entrata|uscita|E|U)\s*[|!]*\s*$', re.I)
OPEN = {'OPEN', 'COVERED', 'RESOLVED'}


def _clock(value):
    if not isinstance(value, str) or not CLOCK.fullmatch(value):
        return None
    value = value.replace('.', ':').replace(',', ':').zfill(5)
    return value if value < '24:01' else None


def _clocks(target):
    evidence = target.get('evidence') or {}
    explicit = {v for v in (target.get('time'), evidence.get('time')) if v}
    if explicit:
        clocks = {_clock(v) for v in explicit}
        return tuple(sorted(clocks)) if len(clocks) == 1 and None not in clocks else None
    if evidence.get('kind') not in KINDS:
        return ()
    # Expected direction slots are not evidence of a printed clock.
    if target.get('direction'):
        return ()
    clocks = [_clock(v) for v in CLOCK.findall(evidence.get('text') or '')]
    if None in clocks or len(clocks) != len(set(clocks)):
        return None
    return tuple(sorted(clocks))


def _direction(target, clocks):
    evidence = target.get('evidence') or {}
    values = {v for v in (target.get('direction'), evidence.get('direction')) if v}
    if len(clocks) == 1 and evidence.get('kind') == 'movement_record':
        found = DIRECTION_LABEL.search(evidence.get('text') or '')
        if found:
            values.add(found[1][0].upper() if found[1].lower() != 'uscita' else 'U')
    if len(values) > 1 or values - {'E', 'U'}:
        return False
    return next(iter(values), None)


def _constraints(items):
    dates, days, weekdays = set(), set(), set()
    for item in items:
        if (item.get('weekday_mismatch') or item.get('alternatives')
                or item.get('status') == 'conflict'
                or item.get('reason') in ('engine_conflict', 'error_day_weekday_mismatch')
                or 'discordanti' in str(item.get('reason') or '').lower()):
            return None
        try:
            if item.get('date'):
                dates.add(date.fromisoformat(item['date']).isoformat())
            dates.update(datetime.strptime(s, '%d/%m/%Y').date().isoformat()
                         for s in DATE_TEXT.findall(item.get('text') or ''))
            if item.get('day') not in (None, '', 0, '0', '00'):
                day = int(item['day'])
                if not 1 <= day <= 31:
                    return None
                days.add(day)
        except (ValueError, TypeError):
            return None
        if item.get('dow'):
            weekdays.add(item['dow'])
    if max(map(len, (dates, days, weekdays))) > 1:
        return None
    return dates, days, weekdays


def _compatible(full, constraints):
    dates, days, weekdays = constraints
    try:
        actual = date.fromisoformat(full)
    except (ValueError, TypeError):
        return False
    return ((not dates or full in dates) and (not days or actual.day in days)
            and (not weekdays or calendar_dow(actual) in weekdays))


def _documentary(entity, attrs):
    if direction_inferred(entity):
        return False
    for evidence in [entity.get('ai_evidence') or {}, *entity.get('ai_confirmations', ())]:
        if (evidence.get('direction_method') or {}).get('method') != 'observed':
            continue
        if evidence.get('observed_date') == attrs['date']:
            return True
        if (evidence.get('date_method') in ('ai_period_and_day', 'parser_period_and_day')
                and str(evidence.get('observed_day')).zfill(2) == attrs['date'][-2:]):
            return True
    return False


def _box(boxes):
    valid = [b for b in boxes if isinstance(b, (tuple, list)) and len(b) == 4
             and all(isinstance(v, (int, float)) and math.isfinite(v) for v in b)
             and 0 <= b[0] < b[2] <= 1 and 0 <= b[1] < b[3] <= 1]
    if not valid:
        return None
    return (min(b[0] for b in valid), min(b[1] for b in valid),
            max(b[2] for b in valid), max(b[3] for b in valid))


class SpatialRows:
    """Only compare positions in the same verified, upright layout revision."""

    def __init__(self, page, events):
        layout = page['integration_context'].get('spatial_context') or {}
        self.anchors = Anchors(layout)
        self.revision = self.anchors.geom['layout_revision']
        if not self.revision or self.revision != (page.get('geometry') or {}).get('layout_revision'):
            self.revision = None
        self.layout = layout
        self.rows = {}
        self.positions = {}
        if not self.revision:
            return
        for line, item in self.anchors.lines.items():
            direct = normalize_box(item_box(item), self.anchors.geom)
            anchor = self.anchors.locate({'line_id': line}, row=True)
            self.rows[line] = _box(anchor.boxes) or direct
        for gap in page['gaps']:
            target = page['integration_context']['targets'].get(gap.get('integration_target')) or {}
            line = target.get('line')
            anchor = gap.get('anchor') or {}
            if line and not self.rows.get(line) and anchor.get('layout_revision') == self.revision:
                self.rows[line] = _box(anchor.get('boxes') or ())
        for entity, _ in events:
            anchor = entity.get('anchor') or {}
            # A refined AI bbox is in the current layout; do not confuse it
            # with a parser anchor or an unrotated PDF bbox.
            positions = []
            if anchor.get('layout_revision') == self.revision and anchor.get('method') == 'pdf_rotation_and_overlap':
                positions.append((_box(anchor.get('boxes') or ()), anchor.get('point')))
            for evidence in [entity.get('ai_evidence') or {}, *entity.get('ai_confirmations', ())]:
                bbox = evidence.get('reported_bbox')
                if not _box([bbox]):
                    continue
                refined = refine_position({'spatial_anchor': {'coordinate_space': PDF, 'boxes': [bbox]}}, layout,
                                          anchors=self.anchors, include_tokens=False)
                if refined and refined['layout_revision'] == self.revision:
                    positions.append((_box(refined['boxes']), refined.get('point')))
            self.positions[entity['id']] = [(b, p) for b, p in positions if b or p]

    def relation(self, line, ident):
        row = self.rows.get(line)
        positions = self.positions.get(ident, ())
        if not row or not positions:
            return None
        matches = []
        for box, point in positions:
            if box:
                dy = abs((row[1] + row[3] - box[1] - box[3]) / 2)
                height = max(row[3]-row[1], box[3]-box[1])
                # Large, page-wide boxes are not a location witness.
                if height > .04:
                    continue
                matches.append(dy <= min(.01, .75 * height)
                               and min(row[2], box[2]) > max(row[0], box[0]))
            elif point:
                matches.append(row[0] <= point[0] <= row[2] and row[1] <= point[1] <= row[3])
        if not matches:
            return None
        return all(matches)

    def adjacent(self, a, b, *, direction=False):
        first, second = self.rows.get(a), self.rows.get(b)
        if not first or not second:
            return False
        height = max(first[3]-first[1], second[3]-second[1])
        dy = (second[1]+second[3]-first[1]-first[3])/2
        if height > .04 or not 0 < dy <= min(.035, 2.5*height):
            return False
        if direction:
            return min(first[2], second[2]) >= max(first[0], second[0]) - 2*height
        return second[0] >= first[0] - 2*height


def _identity(gap, target):
    evidence = target.get('evidence') or {}
    words = tuple((gap.get('anchor') or {}).get('word_indices') or ())
    if words:
        return 'words', words
    for field in ('word_index', 'char_start'):
        if evidence.get(field) is not None:
            return field, evidence[field]
    return None


def _alias(items, clock):
    """Same physical token, or one whole movement record and its clock token."""
    if len(items) <= 1:
        return True
    identities = {_identity(g, t) for g, t in items}
    if len({g.get('integration_target') for g, _ in items}) == 1:
        return len(identities - {None}) <= 1
    if len(identities) == 1 and None not in identities:
        return True
    records = [(g, t) for g, t in items if (t.get('evidence') or {}).get('kind') == 'movement_record']
    tokens = [(g, t) for g, t in items if (t.get('evidence') or {}).get('kind') == 'punch_candidate']
    return (len(records) == 1 and len(tokens) == 1
            and clock in (_clocks(records[0][1]) or ())
            and _clocks(tokens[0][1]) == (clock,))


def _groups(page):
    groups = defaultdict(list)
    targets = page['integration_context']['targets']
    for gap in page['gaps']:
        target = targets.get(gap.get('integration_target')) or {}
        line = target.get('line')
        if (line and gap['reviewable'] and gap['status'] in OPEN
                and gap['type'] in ('unresolved_date', 'unresolved_event')):
            groups[line].append((gap, target))
    return groups


def _fragments(page, groups, spatial):
    """An explicitly printed, clock-free date/direction on an adjacent line.

    No inferred continuity across another clock, header, or physical line.
    Only movement_list has this structural contract.
    """
    if page['page_record'].get('parser_id') != 'movement_list' or not spatial.revision:
        return {}
    order = list(spatial.anchors.lines)
    result = defaultdict(list)
    for index, line in enumerate(order):
        if line not in groups:
            continue
        text = spatial.anchors.lines[line].get('text') or ''
        day = DATE_ONLY.fullmatch(text)
        direction = DIRECTION_ONLY.fullmatch(text)
        if not (day or direction):
            continue
        items = groups[line]
        if not any((t.get('evidence') or {}).get('kind') == 'movement_record' for _, t in items):
            continue
        if any(_clocks(t) != () for _, t in items):
            continue
        neighbor = index + 1 if day else index - 1
        if not 0 <= neighbor < len(order):
            continue
        host = order[neighbor]
        if host not in groups or not any(_clocks(t) for _, t in groups[host]):
            continue
        if not spatial.adjacent(line if day else host, host if day else line, direction=bool(direction)):
            continue
        result[host].append((line, items, text, 'date' if day else 'direction'))
    return result


def _row(page, line, items, fragments, by_clock, physical_dates, spatial):
    row = page['integration_context'].get('row_dates', {}).get(line) or {}
    evidence = [row, *physical_dates.get(line, ())]
    slots = defaultdict(list)
    date_slots = set()
    for gap, target in items:
        item = target.get('evidence') or {}
        evidence.extend((item, {k: target[k] for k in ('date', 'day', 'dow') if k in target}))
        clocks = _clocks(target)
        if clocks is None:
            return None
        if gap['type'] == 'unresolved_date':
            date_slots.update(clocks)
        else:
            for clock in clocks:
                slots[clock].append((gap, target))
    for clock in date_slots:
        slots.setdefault(clock, [])
    if not slots or any(not _alias(items, clock) for clock, items in slots.items()):
        return None
    extra_directions = set()
    for _, fragment_items, text, kind in fragments:
        evidence.extend([t.get('evidence') or {} for _, t in fragment_items])
        if kind == 'date':
            evidence.append({'text': text})
        else:
            direction = DIRECTION_ONLY.fullmatch(text)[1].lower()
            extra_directions.add('U' if direction == 'uscita' or direction == 'u' else 'E')
    constraints = _constraints(evidence)
    if constraints is None or len(extra_directions) > 1 or (extra_directions and len(slots) != 1):
        return None
    candidates = {}
    for clock, occurrences in slots.items():
        directions = {_direction(t, _clocks(t)) for _, t in occurrences}
        if False in directions:
            return None
        directions.discard(None)
        directions.update(extra_directions)
        if len(directions) > 1:
            return None
        by_day = defaultdict(list)
        for entity, attrs in by_clock.get(clock, ()):
            if not _compatible(attrs['date'], constraints) or (directions and attrs['direction'] not in directions):
                continue
            lines = physical_lines(entity)
            if lines and line not in lines:
                continue
            position = spatial.relation(line, entity['id'])
            if position is False:
                continue
            by_day[attrs['date']].append((entity, attrs, position is True or line in lines))
        candidates[clock] = by_day
    nonempty = {clock: by_day for clock, by_day in candidates.items() if by_day}
    if not nonempty:
        return set(), None
    days = set.intersection(*(set(v) for v in nonempty.values()))
    possible = {e['id'] for day in days for by_day in nonempty.values() for e, _, _ in by_day[day]}
    if len(days) != 1:
        return possible, None
    full = next(iter(days))
    selected = {clock: by_day[full] for clock, by_day in nonempty.items()}
    if any(len(found) != 1 for found in selected.values()):
        return possible, None
    selected = {clock: found[0] for clock, found in selected.items()}
    # A missing clock is not negative evidence. Partial rows may propagate
    # only from a strong independent seed (printed full date or position),
    # and a multi-clock target still needs every one of its witnesses.
    if len(nonempty) != len(slots) and not (constraints[0] or any(v[2] for v in selected.values())):
        return possible, None
    # A bare unanchored clock cannot prove an identity by coincidence alone.
    if not (len(selected) > 1 or any(constraints) or any(v[2] for v in selected.values())
            or extra_directions or any(_direction(t, _clocks(t)) in ('E', 'U')
                                       for occurrences in slots.values() for _, t in occurrences)):
        return possible, None
    return possible, (full, selected)


def row_proofs(page, events, accepted, live, proofs, methods):
    """Add only new proofs. Competing occurrences and contrary dates stay open."""
    if not accepted or (page.get('ai_review') or {}).get('status', 'ok') != 'ok':
        return {}
    if page['quality'].get('state_conflict') or any(r['status'] == 'conflicting' for r in page.get('entity_revisions', ())):
        return {}
    groups = _groups(page)
    if not groups or not any(not proofs.get(g['gap_id']) for items in groups.values() for g, _ in items):
        # A duplicate direct claim may still need alias reconciliation.
        direct = [i for items in groups.values() for g, _ in items if g['type'] == 'unresolved_event'
                  and g['gap_id'] not in methods for i in proofs.get(g['gap_id'], ())]
        if len(direct) == len(set(direct)):
            return {}
    spatial = SpatialRows(page, events)
    fragments = _fragments(page, groups, spatial)
    by_clock, physical_dates = defaultdict(list), defaultdict(list)
    for entity, attrs in events:
        by_clock[attrs['time']].append((entity, attrs))
        for line in physical_lines(entity):
            physical_dates[line].append({'date': attrs['date']})
    for entity in live.values():
        if entity['type'] == 'date':
            parent = live.get(entity.get('parent_id'), {})
            line = entity['value'].get('line_id') or parent.get('value', {}).get('line')
            if line and entity['value'].get('date'):
                physical_dates[line].append({'date': entity['value']['date']})

    periods = {o.get('value') for o in (page.get('ai_review') or {}).get('observations', ())
               if o.get('type') == 'period'}
    proposals, possible_owners, occupied = {}, defaultdict(set), defaultdict(set)
    for gap in page['gaps']:
        if gap['type'] == 'unresolved_event':
            target = page['integration_context']['targets'].get(gap.get('integration_target')) or {}
            for ident in proofs.get(gap['gap_id'], ()):
                occupied[ident].add(target.get('line'))
    for line, items in groups.items():
        result = _row(page, line, items, fragments.get(line, ()), by_clock, physical_dates, spatial)
        if not result:
            continue
        possible, proposal = result
        for ident in possible:
            possible_owners[ident].add(line)
        if (proposal and (not periods or proposal[0][:7] in periods)
                and (len(periods) <= 1 or all(
                    any(ev.get('observed_date') == attrs['date'] for ev in
                        [entity.get('ai_evidence') or {}, *entity.get('ai_confirmations', ())])
                    for entity, attrs, _ in proposal[1].values()))):
            proposals[line] = proposal

    audit = {}
    # Establish row witnesses independently; then propagate their dates,
    # clocks and aliases. The existing dependency worklist decides which
    # proofs actually close a gap. Never use a closed gap as a new guess.
    for line, (full, selected) in sorted(proposals.items()):
        ids = {e['id'] for e, _, _ in selected.values()}
        fragment_lines = {f[0] for f in fragments.get(line, ())}
        if (not ids <= accepted or any(not _documentary(e, a) for e, a, _ in selected.values())
                or any(possible_owners[i] != {line} or occupied[i] - ({line} | fragment_lines) for i in ids)):
            continue
        items = groups[line]
        if any(set(proofs.get(g['gap_id'], ())) - ids for g, _ in items
               if g['type'] == 'unresolved_event'):
            continue
        method = ('ai_row_spatial' if any(v[2] for v in selected.values()) else
                  'ai_row_combination' if len(selected) > 1 else 'ai_row_temporal')
        candidates = [(g, t, None) for g, t in items]
        for fragment, fragment_items, _, kind in fragments.get(line, ()):
            if len(selected) != 1:
                continue
            candidates.extend((g, t, (fragment, kind)) for g, t in fragment_items)
        direct_claims = defaultdict(int)
        for g, _ in items:
            if g['type'] == 'unresolved_event' and g['gap_id'] not in methods:
                for ident in proofs.get(g['gap_id'], ()):
                    direct_claims[ident] += 1
        # Date proofs and event proofs share independent READY witnesses;
        # order is deterministic and dependency cycles remain unresolved.
        for gap, target, fragment in sorted(candidates, key=lambda item: (
                item[0]['type'] != 'unresolved_date', item[0]['gap_id'])):
            key = gap['gap_id']
            clocks = _clocks(target)
            aliases = False
            if gap['type'] == 'unresolved_date':
                witnesses = sorted(ids)
                resolution = 'ai_row_fragment_date' if fragment else 'ai_row_date'
            elif fragment:
                if (target.get('evidence') or {}).get('kind') != 'movement_record' or target.get('direction'):
                    continue
                witnesses = sorted(ids)
                resolution = 'ai_row_fragment_' + fragment[1]
            elif clocks and all(c in selected for c in clocks):
                witnesses = sorted({selected[c][0]['id'] for c in clocks})
                aliases = any(sum(c in (_clocks(t) or ()) for g, t in items
                                  if g['type'] == 'unresolved_event') > 1 for c in clocks)
                resolution = 'ai_row_alias' if aliases else method
            else:
                continue
            if proofs.get(key):
                # Multiple direct proofs for one token used to be rejected
                # by the dependency solver. Only an independently validated
                # alias can change that, and never an already accepted
                # manual/historical resolution.
                if (not aliases or key in methods or set(proofs[key]) != set(witnesses)
                        or gap.get('resolution_method') in ('exact_target', 'semantic_match')):
                    continue
                if not any(direct_claims[i] > 1 for i in witnesses):
                    continue
            proofs[key] = witnesses
            methods[key] = resolution
            audit[key] = dict(line=line, fragment_line=fragment[0] if fragment else None,
                              date=full, clocks=sorted(selected), witnesses=witnesses,
                              spatial=any(v[2] for v in selected.values()))
    return audit
