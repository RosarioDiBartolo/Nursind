"""Anchored, split-line printed periods for diagnostic monthly expectations only."""
from datetime import date
import re

from core.parsing import MONTH_WORDS, calendar_dow, normalize_text, to_dow
from core.semantic.anchors import Anchors

MONTHS = {k:v for k,v in MONTH_WORDS.items() if k in (
    'gennaio','febbraio','marzo','aprile','maggio','giugno','luglio',
    'agosto','settembre','ottobre','novembre','dicembre')}


def _box(anchor):
    boxes=anchor.boxes
    return (min(b[0] for b in boxes),min(b[1] for b in boxes),
            max(b[2] for b in boxes),max(b[3] for b in boxes)) if boxes else None


def assess_period(page):
    """Never infer a month from calendar agreement; preserve all original rows.

    A label and exact month/year must occur within three adjacent physical
    lines. Dates below are derived from that printed period and explicit days,
    not independent full-date witnesses and never admission evidence.
    """
    result = dict(status='HOLD',suggested_period=None,reason='printed_period_missing',
                  rows=[],witnesses=[],publication='PROPOSAL_ONLY',
                  coverage_complete_claimed=False,date_evidence='printed_day_plus_printed_period')
    view = page.get('integration_context') or {}
    source = view.get('page') or {}
    if source.get('source_mismatch') or not source.get('source_digest'):
        return dict(result,status='UNAVAILABLE',reason='source_unbound')
    anchors = Anchors(view.get('spatial_context') or {})
    lines = list(anchors.lines.values())
    uncertain = {i for gap in page.get('gaps',[]) if gap.get('type')=='ocr_quality' and gap.get('status')=='OPEN'
                 for i in gap.get('anchor',{}).get('word_indices',[])}
    physical=[]
    for line in lines:
        # Border-only OCR words do not locate the printed period.
        indices=[i for i in line.get('word_indices',[]) if i in anchors.words and re.search(r'\w',str(anchors.words[i].get('text','')))]
        anchor=anchors.locate(dict(word_indices=indices)) if indices else anchors.locate({})
        physical.append(anchor if anchor.word_indices and _box(anchor) and not uncertain.intersection(anchor.word_indices) else None)
    candidates={}
    for start in range(len(lines)):
        for size in (2,3):
            chunk=lines[start:start+size]
            aa=physical[start:start+size]
            if len(chunk)!=size:
                continue
            # A total in another column may be serialized between month and
            # year. Retain only period-bearing lines, then check physical gaps.
            selected=[(l,a) for l,a in zip(chunk,aa) if re.search(r'\b(mese|periodo|mensile|(19|20)\d{2})\b',normalize_text(l.get('text','')))
                      or any(t in MONTHS for t in re.findall(r'[a-z]+',normalize_text(l.get('text',''))))]
            if len(selected)<2:
                continue
            chunk,aa=zip(*selected)
            if not all(aa):
                continue
            # Bind by actual boxes, not merely serialized reading order.
            if any(not (_box(a)[1]<=_box(b)[1] and 0<=_box(b)[1]-_box(a)[3]<=.04)
                   for a,b in zip(aa,aa[1:])):
                continue
            text=normalize_text(' '.join(str(anchors.words[i].get('text',''))
                                        for a in aa for i in a.word_indices))
            if not re.search(r'\b(mese|periodo|mensile)\b',text) or re.search(r'\b(stampa|stampato|elaborazione)\b',text):
                continue
            tokens=re.findall(r'[a-z]+|\d+',text)
            months={MONTHS[t] for t in tokens if t in MONTHS}
            years={int(t) for t in tokens if re.fullmatch(r'(19|20)\d{2}',t)}
            if len(months)!=1 or len(years)!=1:
                continue
            period=f'{next(iter(years)):04}-{next(iter(months)):02}'
            candidates.setdefault(period,[dict(line_id=l['line_id'],word_indices=list(a.word_indices)) for l,a in zip(chunk,aa)])
    if len(candidates)!=1:
        return dict(result,reason='printed_period_ambiguous' if candidates else 'printed_period_missing')
    period,witnesses=next(iter(candidates.items()))
    rows=[]
    good=set()
    for key,row in (view.get('row_dates') or {}).items():
        line=anchors.lines.get(key)
        anchor=anchors.locate(line,row=True) if line else None
        literal=' '.join(str(anchors.words[i].get('text','')) for i in anchor.word_indices) if anchor else ''
        match=re.match(r'^\s*(\d{1,2})\s+([A-Za-zÀ-ÿ]+)\b',literal)
        reason='row_anchor_unverified'
        value=None
        if match and _box(anchor) and not uncertain.intersection(anchor.word_indices):
            try:
                value=date.fromisoformat(f'{period}-{int(match[1]):02}')
                if int(row.get('day',0))==value.day and to_dow(match[2])==calendar_dow(value):
                    reason=None
                    good.add(value.day)
                else:
                    reason='row_date_conflict'
            except (TypeError,ValueError):
                reason='row_date_conflict'
        rows.append(dict(row_id=key,date=value.isoformat() if value else None,
                         status='HOLD' if reason else 'CONSISTENT',reason=reason))
    return dict(result,status='CANDIDATE' if len(good)>=3 else 'HOLD',
                reason='split_printed_period' if len(good)>=3 else 'insufficient_consistent_rows',
                suggested_period=period if len(good)>=3 else None,printed_period=period,rows=rows,witnesses=witnesses)
