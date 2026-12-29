"""Reproduce unconsumed weekday-grid words on a single frozen reading."""
from collections import defaultdict

from core.events.extraction.parsers import column_punches as grid
from core.pipeline.fingerprints import fingerprint
from core.workspace.weekday_replay_compare import document, iter_preferred_lines


def rejected_cells(layout):
    """Diagnostic lane searches, never a replacement for the signed Analyze trace."""
    lines = list(iter_preferred_lines(document(layout)))
    proof = grid.weekday_grid_proof(lines)
    if not proof:
        return [], 'HOLD_CALENDAR'
    header = (grid.calendar_header(lines, proof) if proof.get('interpretations')
              else grid.inspect_header(lines[proof['header_index']]))
    if not header or header.geometry != 'observed':
        return [], 'HOLD_HEADER'
    columns = header.columns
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
