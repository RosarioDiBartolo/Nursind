"""Admission policy, separate from semantic entity protection and reconciliation."""
from collections import defaultdict

from core.integration.catalog import ALLOWED, allowed_page
from core.integration.page_revisions import active_page_revision, reconcile_page_revisions
from core.pipeline.completion import track_progress

REVIEWABLE = frozenset(ALLOWED | {'UNRECOGNIZED', 'UNSUPPORTED'})


def review_policies(views, history, *, selection=None, generation=None):
    selection = selection or {}
    revisions = defaultdict(list)
    for item in reconcile_page_revisions(views, history):
        revisions[item['page_ref']].append(item)
    result = {}
    for ref, view in track_progress(views.items(), total=len(views), stage='Review | autorizzazioni pagine'):
        override = active_page_revision(revisions[ref])
        page = view['page']
        # A decision in the current history can postdate both published projections.
        state = selection.get(ref) or page.get('functional_state') or page['quality_state']
        if override:
            blocked = state == 'BLOCKED' or page.get('source_mismatch')
            state = override['value']
            permitted = not blocked and state in REVIEWABLE | {'REVIEW_REQUIRED'}
        else:
            permitted = state == 'REVIEW_REQUIRED' if 'functional_state' in page else allowed_page(page)
        receipt = override['revision_id'] if override and permitted else (generation if permitted and not allowed_page(page) else None)
        result[ref] = {'can_review': permitted, 'manual_closed': bool(override and not permitted),
                       'effective_state': state, 'parser_state': page['quality_state'],
                       'authorization': ({'revision_id': receipt,
                           'revision': view['revision'], 'source_digest': page.get('source_digest')}
                           if receipt else None)}
    return result


def materialization_allowed(view, item):
    # Closing admission does not revoke previously accepted additions. A receipt
    # issued by ingest allows additions to originally closed pages only while
    # the exact canonical page and PDF identity remain unchanged.
    receipt = item.get('review_authorization')
    if receipt is not None:
        return bool(receipt.get('revision_id') and receipt.get('revision') == view.get('revision')
                    and receipt.get('source_digest') == view['page'].get('source_digest'))
    if allowed_page(view['page']):
        return True
    # A fill-only manual period is authorized against the exact page/PDF,
    # even when the parser produced no reviewable period target.
    if (item.get('manual_page_period') is True and item.get('kind') == 'period'
            and item.get('source_origin') == 'manual_integration'):
        return bool(item.get('source_digest') and item['source_digest'] == view['page'].get('source_digest')
                    and item.get('revision') == view.get('revision'))
    return False
