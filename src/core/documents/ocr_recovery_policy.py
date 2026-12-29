"""Conservative, non-mutating token OCR recovery policy, independent of parsing."""
import math
import re

LOW_CONFIDENCE = 65
MIN_RETRY_CONFIDENCE = .85
# Direction and complete numeric field must be observed; no guessed direction.
_EXPLICIT = re.compile(r'^([EU])\s*(\d{1,2})[:.,](\d{2})|^([EU])\s*(\d{2})(\d{2})', re.I)
# Only a positively observed E/U marker and a narrow, complete glyph shape.
_GLYPH_CLOCK = re.compile(r'^[|!\[\](){\s]*([EU])\s*([0-9OIlSBZ]{1,2})([:.,])([0-9OIlSBZ]{2})$|^[|!\[\](){\s]*([EU])\s*([0-9OIlSBZ]{4})$', re.I)
_GLYPHS = str.maketrans({'O':'0', 'I':'1', 'L':'1', 'S':'5', 'B':'8', 'Z':'2'})
_COLUMN = re.compile(r'^(\d{1,2})[:.,](\d{2})$')
_TEMPORAL = re.compile(r'\d|gennaio|febbraio|marzo|aprile|maggio|giugno|luglio|agosto|settembre|ottobre|novembre|dicembre', re.I)
RECOVERY_REASONS = ('invalid_clock', 'ambiguous_clock', 'low_confidence')


def explicit_clock(text, *, exact=False):
    match = _EXPLICIT.match(str(text).strip())
    if not match or (exact and match.end() != len(str(text).strip())):
        return None
    if match.end() < len(str(text).strip()) and str(text).strip()[match.end()].isdigit():
        return None
    direction, hours, minutes = match.groups()[:3] if match[1] else match.groups()[3:]
    h, m = int(hours), int(minutes)
    valid = (h < 24 and m < 60) or (h == 24 and m == 0)
    return direction.upper(), h, m, valid


def glyph_clock(text):
    """Return a unique clock-shaped hypothesis, never an extraction or correction."""
    raw = str(text).strip()
    if explicit_clock(raw, exact=True) is not None:
        return None
    m = _GLYPH_CLOCK.fullmatch(raw)
    if not m:
        return None
    direction, first, separator, last = m.groups()[:4] if m[1] else (m[5], m[6][:2], '', m[6][2:])
    if sum(c.isdigit() for c in first+last) < 2:
        return None
    normalized = direction.upper() + (first+separator+last).upper().translate(_GLYPHS)
    parsed = explicit_clock(normalized, exact=True)
    return parsed if parsed and parsed[3] else None


def _column_clock(text):
    match = _COLUMN.fullmatch(str(text).strip())
    if not match:
        return None
    h, m = int(match[1]), int(match[2])
    return (h, m) if (h < 24 and m < 60) or (h == 24 and m == 0) else None


def rejected_clock_strategy(text):
    """Only for an unconsumed token inside a proven punch lane. Never repair it."""
    raw = str(text).strip()
    parsed = explicit_clock(raw, exact=True)
    if parsed:
        return 'PARSER_RECHECK_LITERAL' if parsed[3] else 'LOCAL_OCR'
    if _column_clock(raw) or re.fullmatch(r'\d{4}', raw) and _column_clock(raw[:2]+':'+raw[2:]):
        return 'PARSER_RECHECK_LITERAL'
    if glyph_clock(raw) or re.fullmatch(r'\d{2}[:.,]?\d{2}[0oO]?', raw):
        return 'LOCAL_OCR'
    return 'HOLD_NON_TEMPORAL_WORD'


def _low_score(value):
    return (isinstance(value, (int, float)) and not isinstance(value, bool)
            and math.isfinite(value) and 0 <= value < LOW_CONFIDENCE)


def candidates(layout, *, exclude_word_indices=()):
    """All low-confidence source words plus explicit invalid/malformed clocks.

    Prioritize structurally relevant words using OCR-local line context, without
    requiring an accepted parser event. A row/region planner may exclude words
    that it already scheduled, avoiding duplicate recognizer work.
    """
    result = []
    words = layout.get('words', [])
    excluded = set(exclude_word_indices)
    clock_lines = {w.get('line_id') for w in words if w.get('line_id') is not None and
                   (explicit_clock(w.get('text', '')) or glyph_clock(w.get('text', '')) or
                    _column_clock(w.get('text', '')))}
    for word in words:
        idx = word.get('word_index')
        raw = word.get('text', '')
        if idx in excluded or not isinstance(raw, str) or not raw.strip():
            continue
        clock, glyph = explicit_clock(raw), glyph_clock(raw)
        column = _column_clock(raw)
        confidence = word.get('confidence')
        low = _low_score(confidence)
        if clock and not clock[3]:
            reason, scope, priority = 'invalid_clock', 'explicit_clock', 0
        elif glyph:
            reason, scope, priority = 'ambiguous_clock', 'ambiguous_explicit_clock', 1
        elif not low:
            continue
        elif clock:
            reason, scope, priority = 'low_confidence', 'explicit_clock', 2
        elif column:
            reason, scope, priority = 'low_confidence', 'column_clock', 2
        elif word.get('line_id') in clock_lines:
            reason, scope, priority = 'low_confidence', 'clock_line_token', 3
        elif _TEMPORAL.search(raw):
            reason, scope, priority = 'low_confidence', 'temporal_or_numeric_token', 4
        else:
            reason, scope, priority = 'low_confidence', 'other_text', 5
        box = [word.get(k) for k in ('x0', 'y0', 'x1', 'y1')]
        if not (all(isinstance(x, (int, float)) and math.isfinite(x) for x in box)
                and box[0] < box[2] and box[1] < box[3]):
            continue
        result.append(dict(word_index=idx, original=raw, confidence=confidence, bbox=box,
                           reason=reason, candidate_scope=scope, priority=priority))
    return sorted(result, key=lambda x: (x['priority'], x['bbox'][1], x['bbox'][0]))


def _consensus(readings):
    return len(readings) == 2 and all(isinstance(r.get('score'), (int, float)) and
         math.isfinite(r['score']) and MIN_RETRY_CONFIDENCE <= r['score'] <= 1 and
         isinstance(r.get('text'), str) and r['text'].strip() for r in readings)


def decision(candidate, readings):
    """Record corroboration or review proposals; never promote OCR text here."""
    if not _consensus(readings):
        return {'status': 'unresolved'}
    raw = candidate['original']
    original, glyph = explicit_clock(raw), glyph_clock(raw)
    if original or glyph:
        marker = (original or glyph)[0]
        parsed = [explicit_clock(r['text'], exact=True) for r in readings]
        if not all(p and p[3] and p[0] == marker for p in parsed) or parsed[0] != parsed[1]:
            return {'status': 'unresolved'}
        direction, h, m, _ = parsed[0]
        proposed = f'{direction}{h:02}:{m:02}'
        if original == parsed[0]:
            return {'status': 'same_reading', 'proposed': proposed}
        # Two variants of the same model are correlated evidence, not ground truth.
        status = ('suggested_ambiguous_repair' if glyph else
                  'suggested_invalid_repair' if not original[3] else 'review_changed_valid')
        return {'status': status, 'proposed': proposed}
    column = _column_clock(raw)
    if column:
        parsed = [_column_clock(r['text']) for r in readings]
        if not parsed[0] or parsed[0] != parsed[1]:
            return {'status': 'unresolved'}
        h, m = parsed[0]
        return {'status': 'same_reading' if column == parsed[0] else 'review_changed_valid',
                'proposed': f'{h:02}:{m:02}'}
    # Generic low-confidence text is deliberately retained; two exact visual
    # variants can suggest a revision, not establish a date, direction or clock.
    texts = [r['text'].strip() for r in readings]
    if texts[0] != texts[1]:
        return {'status': 'unresolved'}
    return {'status': 'same_reading' if texts[0] == raw.strip() else 'review_changed_text',
            'proposed': texts[0]}
