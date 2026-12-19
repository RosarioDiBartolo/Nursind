"""Bounded attendance-table OCR retries; only positively anchored regions are read."""

from collections import defaultdict
from statistics import median
import re
from core.documents.ocr_profile import measure, count_page

from core.documents.ocr_structure import (center, clock_value, day_band, header_line,
                                          label_direction, line_words)
from core.documents.ocr_regions import printed_period, header_period
from core.parsing import parse_day_header
from core.pdf import group_words_into_lines

_DAYS_ALPHABET = '0123456789LUNMARGIOVESBDOlunmargiovesbdo. '
_PUNCH_ALPHABET = '0123456789:.,oOAM! '
_NON_PUNCH = re.compile(r'ore|totali?|saldo|causale\d*|orario|turno|anomalie|mensa\d*|giorno|data',re.I)


def _rebuild(layout, words):
    words = sorted(words, key=lambda w:(w['y0'], w['x0']))
    for i, word in enumerate(words):
        word['word_index'] = i
    layout['words'] = words
    layout['lines'] = group_words_into_lines(words, page_index=layout['page_no'], y_tolerance=3.0)


def _overlaps(a, b):
    return (min(a['x1'], b['x1']) > max(a['x0'], b['x0']) and
            min(a['y1'], b['y1']) > max(a['y0'], b['y0']))


def _merge_word(words, new, *, protected, source):
    overlaps = [w for w in words if _overlaps(w, new)]
    if any(protected(w) for w in overlaps):
        return False
    if new.get('confidence', 0) < 50:
        return False
    words[:] = [w for w in words if w not in overlaps]
    words.append({**new, 'ocr_source': source})
    return True


def _recover_header(layout, band, read, stats):
    original, labels = header_line(layout, before=band.top + band.step*.2)
    upper = max(0, band.top - band.step * 3)
    result = read((0, upper, layout['width'], band.top), 6, '', True)
    line, found = header_line(result, before=band.top + band.step*.2)
    if len(found) <= len(labels):
        narrow = max(0, band.top - band.step * 1.2)
        result = read((0,narrow,layout['width'],band.top),7,'',True)
        line, found = header_line(result, before=band.top + band.step*.2)
    if len(found) <= len(labels):
        # Older forms label the whole punch area above the entry/exit subheadings.
        # Bound the retry by observed printed neighbours, never a fixed template.
        attempted=False
        for heading in layout['lines']:
            if not upper <= heading['y0'] < band.top:
                continue
            ws=sorted(line_words(layout,heading),key=lambda w:w['x0'])
            for i,word in enumerate(ws):
                if i==0 or i+1>=len(ws) or not re.fullmatch(r'timbrature|transiti',word['text'],re.I):
                    continue
                if not re.fullmatch(r'ore|totali?|saldo|giustificativi',ws[i+1]['text'],re.I):
                    continue
                result=read((ws[i-1]['x1'],heading['y1'],ws[i+1]['x0'],band.top),7,'',True)
                line,found=header_line(result,before=band.top+band.step*.2)
                attempted=True
                break
            if attempted:
                break
    if not line or len(found) <= len(labels):
        return
    # The candidate must be from the independently read physical header, not a row/footer.
    if original and abs(center(original, 'y') - center(line, 'y')) > band.step * .8:
        return
    words = list(layout['words'])
    for _, _, word in found:
        if _merge_word(words, word, protected=lambda w: bool(label_direction(w['text']) or _NON_PUNCH.fullmatch(w['text'].strip('.,:'))), source='table_header'):
            stats['header_words'] += 1
    if stats['header_words']:
        _rebuild(layout, words)


def _recover_period(layout, band, read, stats):
    upper_lines = [l for l in layout['lines'] if l['y1'] < band.top]
    if header_period(upper_lines) or any(printed_period(l['text']) for l in upper_lines):
        return
    if band.top < band.step * 2.5:
        return  # The upper header is physically absent or too uncertain.
    result = read((0, 0, layout['width'], max(0, band.top-band.step*1.8)), 6, '', False)
    found = [(printed_period(l['text']), l) for l in result['lines'] if printed_period(l['text'])]
    if len({p for p, _ in found}) != 1:
        return
    period, line = found[0]
    words = list(layout['words'])
    for word in line_words(result, line):
        # Merge only independently recognized month/year tokens, never names or print timestamps.
        token = word['text']
        if not (re.fullmatch(str(period[0]), token.strip(',.')) or
                printed_period(f'{token} {period[0]}') == period):
            continue
        if _merge_word(words, word, protected=lambda w: bool(printed_period(f"{w['text']} {period[0]}")),
                       source='period_header'):
            stats['period_words'] += 1
    if stats['period_words']:
        _rebuild(layout, words)


def _row_index(band, y):
    index = round((y - band.first_y) / band.step) + band.first_day
    expected_y = band.first_y + (index-band.first_day)*band.step
    return index if band.first_day <= index <= band.last_day and abs(y-expected_y) <= band.step*.43 else None


def _recover_days(layout, band, read, stats):
    left = max(0, band.left - 3)
    right = min(layout['width'], band.right + max(3, (band.right-band.left)*.18))
    result = read((left, band.top, right, band.bottom), 6, _DAYS_ALPHABET, True)
    protected_rows = {r for line in layout['lines'] if parse_day_header(line['text'])
                      and (r:=_row_index(band, center(line,'y'))) is not None}
    words = list(layout['words'])
    for line in result['lines']:
        parsed = parse_day_header(line['text'])
        row = _row_index(band, center(line, 'y'))
        candidates = line_words(result, line)
        candidates = next((candidates[:n] for n in range(1,len(candidates)+1)
                           if parse_day_header(' '.join(w['text'] for w in candidates[:n]))==parsed),[]) if parsed else []
        if not parsed or row != parsed[0] or row in protected_rows or not candidates:
            continue
        if min(w['confidence'] for w in candidates) < 50:
            continue
        # Whole validated day prefix is a single transaction.
        if any(parse_day_header(w['text']) for w in words if any(_overlaps(w, n) for n in candidates)):
            continue
        words = [w for w in words if not any(_overlaps(w, n) for n in candidates)]
        words.extend({**w, 'ocr_source':'day_column'} for w in candidates)
        protected_rows.add(row)
        stats['days'] += 1
    if stats['days']:
        _rebuild(layout, words)


def _slots(layout, band):
    _, labels = header_line(layout, before=band.top + band.step*.2)
    if len(labels) < 2:
        return []
    gaps = [b[0]-a[0] for a,b in zip(labels,labels[1:]) if b[0]-a[0] > 4]
    if not gaps:
        return []
    typical = median(sorted(gaps)[:max(1,(len(gaps)+1)//2)])
    typical = min(typical,3.2*median(w['x1']-w['x0'] for _,_,w in labels))
    if typical < 5 or typical > layout['width']*.25:
        return []
    slots=[]
    for i,(x, direction, _) in enumerate(labels):
        left_gap = x-labels[i-1][0] if i else typical
        right_gap = labels[i+1][0]-x if i+1<len(labels) else typical
        left = max(band.right+1, x-min(left_gap,typical)*.50)
        right = min(layout['width'], x+min(right_gap,typical)*.50)
        if right-left >= 4:
            slots.append((left,right,direction))
    return slots


def _slot_at(slots, x):
    return next((i for i,(left,right,_) in enumerate(slots) if left <= x < right), None)


def _recover_punches(layout, band, read, stats, *, has_ink=None):
    with measure('region_identification'):
        slots = _slots(layout, band)
    if not slots:
        return
    words = list(layout['words'])
    original = defaultdict(list)
    reliable = set()
    suspect_slots = set()
    suspect = False
    for w in words:
        row, slot = _row_index(band, center(w,'y')), _slot_at(slots, center(w,'x'))
        if row is None or slot is None:
            continue
        value = clock_value(w['text'])
        if value:
            original[(row,slot)].append(value)
            if w.get('confidence',0)>=75:
                reliable.add((row,slot))
            else:
                suspect_slots.add(slot)
        elif w.get('confidence',100) < 75 or re.search(r'\d[:.,]|\d{3,}', w['text']):
            suspect = True
            suspect_slots.add(slot)
    complete_band = band.anchors == band.last_day-band.first_day+1
    selective = has_ink is not None and complete_band
    if selective:
        # A missing recognition is not itself a missing punch. Check the real
        # cell raster; ambiguous or noisy ink conservatively retains recovery.
        with measure('region_identification'):
            for slot,(left,right,_) in enumerate(slots):
                for row in range(band.first_day,band.last_day+1):
                    if slot in suspect_slots or (row,slot) in reliable:
                        continue
                    y=band.first_y+(row-band.first_day)*band.step
                    if has_ink((left,max(band.top,y-band.step*.43),right,min(band.bottom,y+band.step*.43))):
                        suspect_slots.add(slot)
    elif not suspect and original and complete_band:
        return
    # Only observed slot bands. A missing header leaves a real gap, not an inferred column.
    groups = []
    for i,(left,right,_) in enumerate(slots):
        if groups and left <= groups[-1][-1][2]+1:
            groups[-1].append((i,left,right))
        else:
            groups.append([(i,left,right)])
    # Narrow pairs of columns avoid Tesseract merging neighbouring clocks with table noise.
    groups = [g[i:i+2] for g in groups for i in range(0,len(g),2)]
    if selective:
        before=len(groups)
        groups=[g for g in groups if any(slot in suspect_slots for slot,_,_ in g)]
        count_page('table_groups_skipped',before-len(groups))
    groups.sort(key=lambda g:(-sum(1 for row,slot in original if slot in {x[0] for x in g}),g[0][0]))
    for group in groups[:3]:
        left,right = group[0][1],group[-1][2]
        result = read((left,band.top,right,band.bottom),6,_PUNCH_ALPHABET,True)
        candidates = defaultdict(list)
        for w in result['words']:
            row,slot = _row_index(band,center(w,'y')),_slot_at(slots,center(w,'x'))
            if row is None or slot not in {x[0] for x in group} or not clock_value(w['text']):
                continue
            if w.get('confidence',0)>=55:
                candidates[(row,slot)].append(w)
        for key, found in candidates.items():
            values = {clock_value(w['text']) for w in found}
            if len(values)!=1 or key in original:
                if key in original and values != set(original[key]):
                    stats['conflicts'] += 1
                    for w in words:
                        if (_row_index(band,center(w,'y')),_slot_at(slots,center(w,'x')))==key and clock_value(w['text']):
                            w['ocr_conflict'] = True
                continue
            best = max(found,key=lambda w:w['confidence'])
            if _merge_word(words,best,protected=lambda w:bool(clock_value(w['text'])),source='punch_column'):
                stats['punch_words'] += 1
                original[key].append(clock_value(best['text']))
    if stats['punch_words']:
        _rebuild(layout,words)


def recover_table_regions(layout, read, *, has_ink=None):
    """Bounded selective retries, no fabricated dates or conflicting clock replacement."""
    with measure('region_identification'):
        band = day_band(layout)
    if band is None:
        return layout
    stats = {'header_words':0,'period_words':0,'days':0,'punch_words':0,'conflicts':0}
    _, labels = header_line(layout, before=band.top + band.step*.2)
    confidence = median(w['confidence'] for w in layout['words'])
    # In selective mode judge the observed header itself, not unrelated low
    # confidence elsewhere on the page.
    header_confidence = min((w.get('confidence',0) for _,_,w in labels),default=0) if has_ink is not None else confidence
    if len(labels)<4 or header_confidence<70 or labels[0][1]!='E' or any(a[1]==b[1] for a,b in zip(labels,labels[1:])):
        _recover_header(layout, band, read, stats)
    _recover_period(layout, band, read, stats)
    if band.anchors < band.last_day-band.first_day+1:
        _recover_days(layout, band, read, stats)
    _recover_punches(layout, band, read, stats, has_ink=has_ink)
    layout['ocr_table_recovery'] = stats
    return layout
