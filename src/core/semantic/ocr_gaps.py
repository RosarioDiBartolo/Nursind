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
    clock_indices.update(c['page_word_index'] for c in evidence.get('punches', ())
                         if c.get('page_word_index') is not None)
    ambiguous = {c['page_word_index']: c for c in evidence.get('uncertain', ())
                 if c.get('reason') == 'ambiguous_ocr_clock_token' and c.get('page_word_index') is not None}
    contextual = {c['page_word_index']: c for c in evidence.get('attendance_tokens', ())
                  if c.get('page_word_index') is not None
                  and c['page_word_index'] not in date_indices}
    emitted_ambiguous = set()
    for word in words:
        token = word.get('text', '')
        reasons = []
        relevant = word['word_index'] in linked or bool(EXPLICIT_CLOCK.search(token))
        is_date_part = word['word_index'] in date_indices and re.search(r'\d', token)
        score = word['confidence']
        corroboration = word.get('ocr_recovery') or {}
        if relevant and not is_date_part and not DATE.search(token) and (CLOCK.search(token) or word['word_index'] in clock_indices):
            score = max(score, corroboration.get('clock_confidence', 0))
        if word['word_index'] in ambiguous or word['word_index'] in contextual:
            item = ambiguous.get(word['word_index']) or contextual[word['word_index']]
            if 0 <= score < confidence_threshold:
                yield {**item, 'reason': 'low_confidence_attendance_token', 'confidence': word['confidence']}
                emitted_ambiguous.add(word['word_index'])
        if (word['word_index'] not in ambiguous and word['word_index'] not in contextual
                and relevant and (CLOCK.search(token) or DATE.search(token) or is_date_part
                          or word['word_index'] in clock_indices)
                and 0 <= score < confidence_threshold):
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
    for item in evidence.get('uncertain', ()):
        if item.get('reason') == 'ambiguous_ocr_clock_token':
            if item.get('page_word_index') not in emitted_ambiguous:
                yield item
        elif words:
            yield {**item, 'reason': ('continuation_date_unproven'
                   if item.get('reason') == 'continuation_date_unproven' else 'uncertain_clock_signals')}


def reconcile_ocr_gaps(page, decisions):
    """An independently confirmed READY punch can cover a low-quality token.

    Never close due to page-average confidence or merely an empty AI response.
    """
    from core.semantic.models import event_pairing_status
    from core.integration.revision_values import event_attributes
    from core.semantic.gap_association import observed
    from core.semantic.gap_calendar_override import Positions

    if (page.get('ai_review') or {}).get('status') != 'ok':
        return
    confirmed = {d.get('observation_id') for d in decisions
                 if d.get('observation_id') and d.get('action') in ('added','updated','confirmed')}
    if not confirmed:
        return
    events = [(e,event_attributes(e)) for e in page['entities']
              if e['type'] == 'event' and event_pairing_status(e) == 'READY']
    # Compare independently reported boxes with the uncertain token. An
    # inherited parser anchor links the event but cannot corroborate it.
    positioned = []
    for entity, attrs in events:
        witnesses = [w for w in [entity.get('ai_evidence') or {}, *entity.get('ai_confirmations', ())]
                     if w.get('observation_id') in confirmed and observed({'ai_evidence': w}, attrs)]
        if witnesses:
            positioned.append((dict(entity,anchor={},ai_evidence={},ai_confirmations=witnesses), attrs))
    positions = Positions(page, positioned)
    for gap in page.get('gaps', ()):
        if (gap['type'] != 'ocr_quality' or gap['status'] != 'OPEN'
                or gap['reason'] != 'low_confidence_date_or_clock'):
            continue
        tokens = set(gap['anchor'].get('word_indices', ()))
        if not tokens:
            continue
        candidates = [(e,attrs) for e,attrs in events
                      if tokens.intersection(e['anchor'].get('word_indices', ()))]
        if len(candidates) != 1:
            continue
        entity, attrs = candidates[0]
        token = (gap.get('ocr_evidence') or {}).get('text', '').strip()
        clock = EXPLICIT_CLOCK.fullmatch(token)
        if (clock and token[0].upper() == attrs['direction']
                and token[1:].strip().replace('.', ':').zfill(5) == attrs['time']
                and positions.relation(positions.boxes(gap['anchor']), entity['id'])):
            gap.update(status='COVERED', resolved_by=[entity['id']],
                       resolution_method='ai_confirmed_ocr_token', resolution_origin='ai_integration')
