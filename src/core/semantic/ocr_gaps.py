"""Concrete OCR uncertainties from individual layout tokens and parser evidence."""
import re

CLOCK = re.compile(r"(?<!\d)(?:[EU]\s*)?\d{1,2}[:.]\d{2}(?!\d)", re.I)
DATE = re.compile(r"\b\d{1,2}[/.-]\d{1,2}[/.-]\d{2,4}\b")
EXPLICIT_CLOCK = re.compile(r"\b[EU]\s*\d{1,2}[:.]\d{2}(?!\d)", re.I)
DEFAULT_CONFIDENCE_THRESHOLD = 65


def ocr_issues(layout, evidence, *, confidence_threshold=DEFAULT_CONFIDENCE_THRESHOLD):
    words = [w for w in layout.get('words', ()) if isinstance(w.get('confidence'), (int, float))]
    dates = [*evidence.get('row_date_evidence', ()), *((evidence.get('page_date') or {}).get('anchors', ()))]
    date_indices = {i for d in dates for i in d.get('word_indices', ())}
    candidates = [*evidence.get('punches', ()), *evidence.get('uncertain', ()), *dates]
    linked = {i for c in candidates for i in c.get('word_indices', ())}
    linked.update(c['page_word_index'] for c in candidates if c.get('page_word_index') is not None)
    clock_indices = {i for c in evidence.get('punches', ()) for i in c.get('word_indices', ())}
    for word in words:
        token = word.get('text', '')
        reasons = []
        relevant = word['word_index'] in linked or bool(EXPLICIT_CLOCK.search(token))
        is_date_part = word['word_index'] in date_indices and re.search(r'\d', token)
        if (relevant and (CLOCK.search(token) or DATE.search(token) or is_date_part
                          or word['word_index'] in clock_indices)
                and 0 <= word['confidence'] < confidence_threshold):
            reasons.append('low_confidence_date_or_clock')
        if relevant and CLOCK.search(token):
            clock = re.search(r'(\d{1,2})[:.](\d{2})', token)
            if clock and (int(clock[1]) > 24 or int(clock[2]) > 59 or (int(clock[1]) == 24 and int(clock[2]))):
                reasons.append('malformed_clock')
        if word.get('ocr_conflict') or word.get('movement_conflict'):
            reasons.append('ocr_layout_conflict')
        for reason in reasons:
            yield dict(reason=reason, word_indices=[word['word_index']], line_id=word.get('line_id'),
                       confidence=word['confidence'], text=token)
    if words:
        for row in evidence.get('rows', ()):
            if row.get('status') == 'unresolved' and not row.get('absence_evidence'):
                yield {**row, 'reason':'ocr_unmatched_daily_row'}
    if words and evidence.get('uncertain'):
        for item in evidence['uncertain']:
            yield {**item, 'reason':'uncertain_clock_signals'}


def reconcile_ocr_gaps(page, decisions):
    """An independently confirmed READY punch can cover a low-quality token.

    Never close due to page-average confidence or merely an empty AI response.
    """
    from core.semantic.models import event_pairing_status
    confirmed = {d.get('entity_id') for d in decisions if d.get('action') in ('added','updated','confirmed')}
    if not confirmed:
        return
    for gap in page.get('gaps', ()):
        if (gap['type'] != 'ocr_quality' or gap['status'] != 'OPEN'
                or gap['reason'] == 'ocr_unmatched_daily_row'):
            continue
        tokens = set(gap['anchor'].get('word_indices', ()))
        if not tokens:
            continue
        candidates = [e for e in page['entities'] if e['type'] == 'event' and event_pairing_status(e) == 'READY'
                      and tokens.intersection(e['anchor'].get('word_indices', ()))]
        if len(candidates) == 1 and candidates[0]['id'] in confirmed:
            gap.update(status='COVERED', resolved_by=[candidates[0]['id']],
                       resolution_method='ai_confirmed_ocr_token', resolution_origin='ai_integration')
