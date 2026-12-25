"""Apply an explicit, source-bound OCR recovery overlay without rewriting Extract."""
from copy import deepcopy
import re
from collections import defaultdict
from pathlib import Path

from core.drive.io_json import load_json
from core.pipeline.fingerprints import fingerprint
from core.documents.ocr_recovery_policy import explicit_clock, glyph_clock
from core.documents.ocr_structure import clock_value

SCHEMA = 'nursind.ocr_recovery.approved.v1'
_EXPLICIT = re.compile(r'^([EUeu])\s*(\d{1,2})([:.,])(\d{2})|^([EUeu])\s*(\d{2})(\d{2})')
_COLUMN = re.compile(r'^(\d{1,2})([:.,])(\d{2})')


def load_approved(root, lot):
    p = Path(root) / 'ocr_recovery/approved.json'
    if not p.is_file():
        return {}
    report = load_json(str(p))
    if report.get('schema') != SCHEMA or report.get('lot') != lot:
        raise ValueError('Invalid approved OCR overlay identity')
    docs = defaultdict(list)
    keys = set()
    for item in report['edits']:
        identity = item['identity']
        key = (identity['file_id'], identity['page_no'], item['word_index'])
        if identity['lot'] != lot or key in keys or item['kind'] not in ('visual_change', 'corroborated'):
            raise ValueError('Invalid or duplicate approved OCR token')
        keys.add(key)
        docs[identity['file_id']].append(item)
    return dict(docs)


def replacement(original, proposed, *, visual_change=False):
    """Change only the clock component; retain printed annotation and format."""
    # Malformed compact OCR can be repaired only after explicit visual approval,
    # and only to its uniquely normalized, same-direction glyph hypothesis.
    glyph = glyph_clock(original)
    if glyph:
        value = explicit_clock(proposed, exact=True)
        if not visual_change or value != glyph:
            raise ValueError('Malformed recovery requires matching visual approval')
        direction, h, m, _ = value
        return direction + f'{h:02}:{m:02}'
    match = _EXPLICIT.match(original)
    if match:
        value = explicit_clock(proposed, exact=True)
        prior = explicit_clock(original)
        if not value or not value[3] or not prior or value[0] != prior[0]:
            raise ValueError('Recovery cannot change direction')
        direction, h, m, _ = value
        separator = match[3] or ''
        return direction + f'{h:02}{separator}{m:02}' + original[match.end():]
    match = _COLUMN.match(original)
    if not match or not clock_value(proposed) or not re.fullmatch(r'\d{2}:\d{2}', proposed):
        raise ValueError('Invalid column recovery token')
    return proposed.replace(':', match[2]) + original[match.end():]


def apply_overlay(payload, entries, *, source_doc=None):
    if not entries:
        return payload
    result = deepcopy(payload)
    pages = {int(p['page_no']):p for p in result['layout']['pages']}
    grouped = defaultdict(list)
    for item in entries:
        i = item['identity']
        if (i['file_id'] != payload['source']['file_id'] or
                i['source_digest'] != payload['extraction']['source_sha256'] or
                (source_doc is not None and Path(i['document']) != Path(source_doc))):
            raise ValueError('Stale approved OCR source')
        grouped[int(i['page_no'])].append(item)
    for page_no, edits in grouped.items():
        page = pages[page_no]
        layout_digest = fingerprint(page)
        if any(layout_digest != x['identity']['layout_digest'] for x in edits):
            raise ValueError('Stale approved OCR layout')
        words = {w['word_index']:w for w in page['words']}
        changed = {}
        for item in edits:
            w = words[item['word_index']]
            if w['text'] != item['original'] or [w[k] for k in ('x0','y0','x1','y1')] != item['bbox']:
                raise ValueError('Stale approved OCR token')
            old = w['text']; proposed=item['proposed']
            # Independently supplied visual checks gate changed values. Concordant reads never change text.
            if item['kind']=='visual_change':
                new = replacement(old, proposed, visual_change=True)
                changed[w['word_index']] = (old, new)
                w['text'] = new
            else:
                new = replacement(old, proposed)
                if explicit_clock(old):
                    if explicit_clock(old) != explicit_clock(new):
                        raise ValueError('Corroboration changes clock')
                elif clock_value(old) != clock_value(new):
                    raise ValueError('Corroboration changes column clock')
            evidence = {'kind':item['kind'], 'original_text':old, 'original_confidence':w.get('confidence'),
                        'clock_confidence':item['clock_confidence'], 'proposed':proposed, 'review_ref':item['review_ref']}
            w['ocr_recovery'] = evidence
            # A visual correction or a complete unannotated token may use the
            # new recognition score. For annotated clocks keep raw confidence.
            clean = explicit_clock(w['text'],exact=True) or re.fullmatch(r'\d{1,2}[:.,]\d{2}',w['text'])
            if item['kind']=='visual_change':
                w['confidence'] = item['clock_confidence']
            elif clean:
                w['confidence'] = max(w.get('confidence') or 0, item['clock_confidence'])
        for line in page.get('lines',[]):
            ids=line.get('word_indices',[])
            if not any(i in changed for i in ids):
                continue
            original_text=' '.join(changed[i][0] if i in changed else words[i]['text'] for i in ids)
            new_text=' '.join(words[i]['text'] for i in ids)
            if line['text'].strip()==original_text.strip():
                line['text']=new_text
            else:
                for i in ids:
                    if i in changed:
                        old,new=changed[i]
                        if line['text'].count(old)!=1:
                            raise ValueError('Ambiguous OCR line replacement')
                        line['text']=line['text'].replace(old,new,1)
    result['ocr_recovery_overlay']={'schema':SCHEMA,'digest':fingerprint(entries),'cells':len(entries)}
    return result
