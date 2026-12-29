"""Reproduce unconsumed weekday-grid words on a single frozen reading."""
from collections import defaultdict

from core.events.extraction.parsers import column_punches as grid
from core.pipeline.fingerprints import fingerprint
from core.workspace.weekday_replay_compare import document, iter_preferred_lines


def observed_calendar(layout):
    """Reuse the parser proof even on a reading without any emitted events."""
    if not layout.get('lines') or not layout.get('page_no'):
        return None, 'HOLD_CALENDAR'
    lines = list(iter_preferred_lines(document(layout)))
    proof = grid.weekday_grid_proof(lines)
    if not proof:
        return None, 'HOLD_CALENDAR'
    header = (grid.calendar_header(lines, proof) if proof.get('interpretations')
              else grid.inspect_header(lines[proof['header_index']]))
    if not header or header.geometry != 'observed':
        return None, 'HOLD_HEADER'
    return (lines, proof, header.columns), 'DIAGNOSTIC_ONLY'


def calendar_geometry(calendar):
    lines, proof, columns = calendar
    dates = {lines[i].line_id: (day.isoformat(), min(lines[i].words, key=lambda w: w['x0']))
             for i, day in proof['rows'].items()}
    lanes = []
    for j, (x, direction, number) in enumerate(columns):
        if direction not in ('E', 'U'):
            continue
        bounded = 0 < j < len(columns)-1
        lanes.append(dict(x=x, direction=direction, number=number, kind='observed_header',
                          header_line=lines[proof['header_index']].line_id,
                          support='weekday_calendar', bounded=bounded,
                          left=(columns[j-1][0]+x)/2 if bounded else x,
                          right=(columns[j+1][0]+x)/2 if bounded else x))
    return dates, lanes


def rejected_cells(layout, *, calendar=None):
    if calendar is None:
        calendar, status = observed_calendar(layout)
        if not calendar:
            return [], status
    lines, proof, columns = calendar
    support = grid.weekday_grid_slot_support(lines, columns, proof)
    revision = fingerprint(layout)
    searches = []
    for row, day in proof['rows'].items():
        line = lines[row]
        groups = grid.weekday_grid_clock_groups(line, columns, proof['pitch'], support)
        consumed = {w['word_index'] for group, _, _ in groups for _, w in group}
        slots = defaultdict(list)
        for word in line.words:
            slot = grid._observed_slot(word, columns)
            if slot is not None:
                slots[slot].append(word)
        for slot, words in slots.items():
            if not 0 < slot < len(columns)-1 or len(words) != 1:
                continue
            word, = words
            idx = word['word_index']
            if idx in consumed:
                continue
            x, direction, number = columns[slot]
            left = (columns[slot-1][0]+x)/2
            right = (columns[slot+1][0]+x)/2
            anchor = min(line.words, key=lambda w: w['x0'])
            center = (anchor['y0']+anchor['y1'])/2
            aligned = abs((word['y0']+word['y1'])/2-center) <= .4*proof['pitch']
            supported = (aligned and slot in support and direction in ('E', 'U')
                         and grid._grid_slot(word, anchor, columns, proof['pitch'], support) == slot)
            searches.append(dict(
                search_id=fingerprint([revision, line.line_id, slot, idx]),
                kind='expected_punch_lane', line_id=line.line_id, row_id=line.line_id,
                lane_id=slot, expected_date=day.isoformat(), word_indices=[idx],
                status='TOKENS_FOUND_NO_GEOMETRY_CANDIDATE',
                reason='GRID_CLOCK_REJECTED' if supported else 'GRID_SLOT_NOT_PROVEN',
                confidence=dict(semantic='BOUND_ROW_DATE_SUPPORTED_LANE' if supported else 'UNDETERMINED'),
                search_bbox=[left/layout['width'], word['y0']/layout['height'],
                             right/layout['width'], word['y1']/layout['height']],
                observed_header=[direction, number], row_pitch=proof['pitch']))
    return searches, 'DIAGNOSTIC_ONLY'


def calendar_searches(layout, lanes):
    """Retain detector links while using the parser's observed column boundaries."""
    try:
        calendar, status = observed_calendar(layout)
        if not calendar:
            return {}, {}, lanes, status
        dates, columns = calendar_geometry(calendar)
        rejected, _ = rejected_cells(layout, calendar=calendar)
    except (ValueError, KeyError, IndexError, TypeError, AttributeError, ZeroDivisionError):
        return {}, {}, lanes, 'HOLD_MALFORMED_CALENDAR'
    residuals = {(r['line_id'], tuple(r['word_indices'])): r for r in rejected}
    original = {(c.get('header_line'), c['x'], c['direction']): c for c in lanes}
    for c in columns:
        prior = original.get((c['header_line'], c['x'], c['direction']))
        if prior:
            c['detector_key'] = fingerprint(prior)
            c['header_box'] = prior.get('header_box')
    return dates, residuals, columns, status
