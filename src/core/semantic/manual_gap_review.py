"""Reversible operator acknowledgements; never invent or modify a punch."""
from core.drive.io_json import load_json, write_json
from core.pipeline.fingerprints import fingerprint

REVIEWS = 'integration/manual_page_reviews.json'
MANUAL = 'MANUAL_CLOSED'


def load_reviews(root):
    path = root / REVIEWS
    return load_json(str(path)) if path.is_file() else {}


def original_gap(gap):
    # Only the manual status is reversible. Automatic decisions are untouched.
    if gap['status'] != MANUAL:
        return gap
    result = dict(gap, status=gap.get('manual_previous_status', 'OPEN'))
    result.pop('manual_previous_status', None)
    return result


def reviewed_gaps(page):
    return {g['gap_id']: fingerprint(g) for g in map(original_gap, page['gaps'])
            if g['status'] in {'OPEN','CONFLICTING'} and g.get('reviewable', True) and g.get('type')!='missing_daily_row' and not (g.get('type')=='unresolved_event' and g.get('reason')=='ambiguous_ocr_clock_token')}


def apply_gap(gap, review, *, acknowledge_ai=False):
    # Individually confirmed OCR evidence belongs to a separate manual source,
    # not the page-wide review toggle. Composition replays it from the base.
    if (gap.get('manual_confirmation_revision') or gap.get('type')=='missing_daily_row'
            or (gap.get('type')=='unresolved_event' and gap.get('reason')=='ambiguous_ocr_clock_token')):
        return gap
    base = original_gap(gap)
    if base.get('type') == 'ai_review' and not acknowledge_ai:
        return base
    if (review is not None and base['status'] in {'OPEN','CONFLICTING'} and base.get('reviewable', True)
            and review.get(base['gap_id']) == fingerprint(base)):
        return dict(base, status=MANUAL, **({'manual_previous_status':base['status']} if base['status'] != 'OPEN' else {}))
    return base


def apply_page(page, review, *, acknowledge_ai=False):
    gaps = [apply_gap(gap, review, acknowledge_ai=acknowledge_ai) for gap in page['gaps']]
    from core.semantic.page_state import refresh_state
    return refresh_state(dict(page, gaps=gaps, quality=dict(page['quality']), page_record=dict(page['page_record'])))


def submit_review(root, *, document_id, page_ref, expected_generation, checked):
    """Save only the exact residual evidence displayed in the active Effective."""
    from core.pipeline.task_store import run_lease
    from core.semantic.source import parser_lock
    from core.semantic.publication import read_page
    from core.semantic.inspection import available_generations
    if type(checked) is not bool:
        raise ValueError('Boolean review required')
    with run_lease(parser_lock(root)):
        active = available_generations(root)['effective']
        if not active or active['generation'] != expected_generation:
            raise ValueError('Effective changed; refresh Explorer')
        page = read_page(root, 'effective', document_id, page_ref, active)
        if page['page_record'].get('source_mismatch'):
            raise ValueError('Source mismatch')
        reviews = load_reviews(root)
        if checked:
            reviews[page_ref] = reviewed_gaps(page)
        else:
            reviews.pop(page_ref, None)
        path = root / REVIEWS
        path.parent.mkdir(parents=True, exist_ok=True)
        write_json(str(path), reviews)
        return {'manual_reviewed': checked}
