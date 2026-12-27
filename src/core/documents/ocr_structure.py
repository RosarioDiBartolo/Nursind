"""Positive, page-local OCR evidence for orientation and attendance table geometry."""

from dataclasses import dataclass
import re
from statistics import median

from core.parsing import parse_day_header

_TITLE = re.compile(r'timbratur|cartellino|rilevazione\s+presenze', re.I)
_LABEL = re.compile(r'(ent(?:r(?:ata)?)?|ingresso|usc(?:ita)?)([1-9ilz]?)$', re.I)
_DIRECTIONAL_CLOCK = re.compile(r'([EU])\s*((?:[01]?\d|2[0-4])[:,.][0-5]\d)$', re.I)
_CLOCK = re.compile(r'(?P<h>[01]?\d|2[0-4])[:,.](?P<m>[0-5]\d)[oOAM!?]?$', re.I)


def center(word, axis):
    return (word[f'{axis}0'] + word[f'{axis}1']) / 2


def clock_value(text):
    m = _CLOCK.fullmatch(str(text).strip())
    if m and (m['h'] != '24' or m['m'] == '00'):
        return f'{int(m["h"]):02}:{m["m"]}'
    return None


def label_direction(text):
    m = _LABEL.fullmatch(re.sub(r'[^a-z0-9]', '', str(text).lower()))
    return ('U' if m[1].startswith('usc') else 'E') if m else None


def line_words(layout, line):
    by_index = {w['word_index']: w for w in layout['words']}
    return [by_index[i] for i in line.get('word_indices', []) if i in by_index]


def labels_in(words):
    return [(center(w, 'x'), label_direction(w['text']), w) for w in words
            if label_direction(w['text'])]


def header_line(layout, before=None):
    """Select only a line with both positively recognized entry and exit labels."""
    candidates = []
    by_index = {w['word_index']: w for w in layout['words']}
    for line in layout['lines']:
        if before is not None and line['y0'] >= before:
            continue
        if parse_day_header(line['text']):
            continue
        labels = sorted(labels_in([by_index[i] for i in line['word_indices'] if i in by_index
                                  and (before is None or center(by_index[i],'y')<before)]), key=lambda x:x[0])
        if {x[1] for x in labels} == {'E', 'U'}:
            candidates.append((line, labels))
    return max(candidates, key=lambda x:len(x[1]), default=(None, []))


@dataclass(frozen=True)
class DayBand:
    top: float
    bottom: float
    step: float
    first_day: int
    last_day: int
    first_y: float
    left: float
    right: float
    anchors: int


def day_band(layout):
    """Fit row spacing only to observed, monotonically increasing printed day labels."""
    rows = []
    by_index = {w['word_index']: w for w in layout['words']}
    for line in layout['lines']:
        day = parse_day_header(line['text'])
        if not day:
            continue
        words = [by_index[i] for i in line['word_indices'] if i in by_index]
        prefix = next((words[:n] for n in range(1, min(4, len(words)) + 1)
                       if parse_day_header(' '.join(w['text'] for w in words[:n])) == day), [])
        if prefix:
            rows.append((day[0], median(center(w, 'y') for w in prefix),
                         min(w['x0'] for w in prefix), max(w['x1'] for w in prefix)))
    if len(rows) < 3:
        return None
    # A single misread day (17 -> 7) must not split an otherwise coherent month.
    # Fit the strongest regular sequence to observed anchors, never add a day from the fit.
    rows = sorted(rows, key=lambda r:r[1])[:100]
    best = None
    for i, a in enumerate(rows):
        for b in rows[i+1:]:
            if b[0]-a[0]<2 or abs(a[2]-b[2])>12:
                continue
            step=(b[1]-a[1])/(b[0]-a[0])
            if not 3<=step<=layout['height']/8:
                continue
            offset=a[1]-a[0]*step
            inliers={}
            for r in rows:
                residual=abs(r[1]-(offset+r[0]*step))
                if residual<=step*.32 and abs(r[2]-a[2])<=12:
                    if r[0] not in inliers or residual<inliers[r[0]][0]:
                        inliers[r[0]]=(residual,r)
            score=(len(inliers),-sum(v[0] for v in inliers.values()))
            if best is None or score>best[0]:
                best=(score,step,offset,[v[1] for v in inliers.values()])
    if best is None or best[0][0]<3:
        return None
    _,step,offset,rows=best
    rows=sorted(rows,key=lambda r:r[0])
    step=median((b[1]-a[1])/(b[0]-a[0]) for a,b in zip(rows,rows[1:]))
    offset=median(r[1]-r[0]*step for r in rows)
    first, last = rows[0], rows[-1]
    x0, x1 = median(r[2] for r in rows), median(r[3] for r in rows)
    first_y = offset + first[0] * step
    return DayBand(first_y-step*.5, offset+last[0]*step+step*.5, step,
                   first[0], last[0], first_y, x0, x1, len(rows))


def directional_geometry(words):
    """Explicit E/U clocks distinguish page orientation from rotated word crops.

    This is orientation evidence only: neither dates nor missing events follow
    from geometry. Require repeated horizontal entry-before-exit rows.
    """
    clocks = [(w, m[1].upper()) for w in words
              if (m := _DIRECTIONAL_CLOCK.fullmatch(str(w.get('text', '')).strip()))
              and clock_value(m[2]) and w['x1'] > w['x0'] and w['y1'] > w['y0']]
    vertical = sum((w['y1']-w['y0']) >= 1.5*(w['x1']-w['x0']) for w, _ in clocks)
    horizontal = [(w, d) for w, d in clocks if (w['x1']-w['x0']) >= 1.5*(w['y1']-w['y0'])]
    rows = []
    tolerance = max(2., median(w['y1']-w['y0'] for w, _ in horizontal)*.75) if horizontal else 2.
    for w, direction in sorted(horizontal, key=lambda x:center(x[0], 'y')):
        y = center(w, 'y')
        if not rows or abs(y-rows[-1][0]) > tolerance:
            rows.append((y, []))
        rows[-1][1].append((center(w,'x'), direction))
    paired = sum('EU' in ''.join(d for _, d in sorted(row)) for _, row in rows)
    return dict(explicit_clocks=len(clocks), vertical_clocks=vertical,
                horizontal_clocks=len(horizontal), horizontal_paired_rows=paired)


def sideways_clock_evidence(metrics):
    n = metrics.get('explicit_clocks', 0)
    return n >= 6 and metrics.get('vertical_clocks', 0) >= .75*n


def upright_clock_evidence(metrics):
    n = metrics.get('explicit_clocks', 0)
    return (n >= 6 and metrics.get('horizontal_clocks', 0) >= .8*n
            and metrics.get('horizontal_paired_rows', 0) >= 3
            and metrics.get('title') and metrics['median'] >= 85)


def evidence(layout):
    words = layout['words']
    days = len({d[0] for line in layout['lines'] if (d:=parse_day_header(line['text']))})
    band = day_band(layout)
    _, labels = header_line(layout)
    directions = ''.join(direction for _, direction, _ in labels)
    return {'days': days, 'ordered_days': band.anchors if band else 0,
            'labels': len(labels), 'punch_pairs': directions.count('EU'),
            'title': any(_TITLE.search(l['text']) for l in layout['lines']),
            'median': median(w['confidence'] for w in words) if words else 0,
            'clocks': sum(clock_value(w['text']) is not None for w in words),
            'word_count': len(words), **directional_geometry(words)}


def rotation_improves(base, candidate):
    # RapidOCR can read sideways individual crops at very high confidence.
    # Prefer independently coherent horizontal E/U rows, even if the date
    # column has not yet been recognized. Never infer the missing dates here.
    if (upright_clock_evidence(candidate)
            and (not base.get('word_count', 1) or sideways_clock_evidence(base))
            and candidate.get('explicit_clocks', 0) >= .85*base.get('explicit_clocks', 0)):
        return True
    structural = (candidate['ordered_days'] >= 6 or
                  candidate['days'] >= 3 and candidate['title'])
    if (structural and candidate['days'] >= base['days'] + 3 and
            (candidate['ordered_days'] > base['ordered_days'] or candidate['title'])):
        return True
    # A cropped day column cannot supply a calendar. Require an attendance
    # title and repeated entry/exit headers on one line, never clocks alone.
    return (base['days'] < 3 and not base.get('labels', 0)
            and candidate['days'] < 3 and candidate['title']
            and candidate.get('punch_pairs', 0) >= 3
            and candidate['clocks'] >= max(12, base['clocks'] + 6)
            and candidate['median'] >= 85)


def cleaning_improves(base, candidate):
    """No confidence-only replacement of a sound attendance layout."""
    if candidate['days'] < base['days'] or candidate['clocks'] < base['clocks']:
        return False
    return (candidate['ordered_days'] > base['ordered_days'] or candidate['labels'] > base['labels']
            or candidate['days'] > base['days'] or
            (candidate['median'] >= base['median'] + 12 and candidate['clocks'] > base['clocks']))
