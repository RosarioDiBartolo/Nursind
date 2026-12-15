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
    return dict(gap, status='OPEN') if gap['status'] == MANUAL else gap


def reviewed_gaps(page):
    return {g['gap_id']: fingerprint(g) for g in map(original_gap, page['gaps'])
            if g['status'] == 'OPEN'}


def apply_gap(gap, review):
    base = original_gap(gap)
    if (review is not None and base['status'] == 'OPEN'
            and review.get(base['gap_id']) == fingerprint(base)):
        return dict(base, status=MANUAL)
    return base


def apply_page(page, review):
    gaps = [apply_gap(gap, review) for gap in page['gaps']]
    return dict(page, gaps=gaps)


def submit_review(root, *, document_id, page_ref, expected_generation, checked):
    """Save only the exact residual evidence displayed in the active Effective."""
    from core.pipeline.task_store import run_lease
    from core.semantic.source import parser_lock
    from core.semantic.publication import manifest, read_page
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
