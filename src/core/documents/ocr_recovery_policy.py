"""Conservative, non-mutating policy for targeted OCR of explicit punches."""
import math
import re

LOW_CONFIDENCE = 65
MIN_RETRY_CONFIDENCE = .85
# Direction and complete numeric field must be observed; no guessed direction.
_EXPLICIT = re.compile(r'^([EU])\s*(\d{1,2})[:.,](\d{2})|^([EU])\s*(\d{2})(\d{2})', re.I)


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


def candidates(layout):
    result = []
    for word in layout.get('words', []):
        clock = explicit_clock(word.get('text', ''))
        if clock is None:
            continue
        confidence = word.get('confidence')
        reason = 'invalid_clock' if not clock[3] else (
            'low_confidence' if isinstance(confidence, (int, float)) and 0 <= confidence < LOW_CONFIDENCE else None)
        if not reason:
            continue
        box = [word.get(k) for k in ('x0', 'y0', 'x1', 'y1')]
        if not (all(isinstance(x, (int, float)) and math.isfinite(x) for x in box)
                and box[0] < box[2] and box[1] < box[3]):
            continue
        result.append(dict(word_index=word.get('word_index'), original=word['text'],
                           confidence=confidence, bbox=box, reason=reason))
    return sorted(result, key=lambda x: (x['reason'] != 'invalid_clock', x['bbox'][1], x['bbox'][0]))


def decision(candidate, readings):
    original = explicit_clock(candidate['original'])
    parsed = [explicit_clock(r.get('text', ''), exact=True) for r in readings]
    if len(parsed) != 2 or not all(p and p[3] and p[0] == original[0] for p in parsed):
        return {'status': 'unresolved'}
    if parsed[0] != parsed[1] or any(not isinstance(r.get('score'), (int, float)) or not math.isfinite(r['score']) or
                                             not MIN_RETRY_CONFIDENCE <= r['score'] <= 1 for r in readings):
        return {'status': 'unresolved'}
    direction, h, m, _ = parsed[0]
    proposed = f'{direction}{h:02}:{m:02}'
    if original == parsed[0]:
        return {'status': 'same_reading', 'proposed': proposed}
    # Two passes of the same model are correlated evidence, not ground truth.
    return {'status': 'suggested_invalid_repair' if not original[3] else 'review_changed_valid',
            'proposed': proposed}
