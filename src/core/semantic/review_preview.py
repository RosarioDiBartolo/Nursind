"""Page-local editing preview; never a published or globally verified result."""
from core.integration.service import reconcile, protected_times
from core.integration.page_revisions import reconcile_page_revisions
from core.integration.observations import reconcile_observations
from core.integration.revision_engine import revision_sources
from core.semantic.merge import merge_page


def preview_page(page, history):
    relevant = [item for item in history if item['page_ref'] == page['page_ref']]
    if not relevant:
        return page
    # Share replay logic, restricted to this page. Global admission checks still
    # run when accepting entity revisions; downstream needs explicit publication.
    view = page['integration_context']
    views = {page['page_ref']: view}
    entries = (reconcile(views, relevant, protected_times(views))
               + reconcile_page_revisions(views, relevant)
               + reconcile_observations(views, relevant)
               + revision_sources(views, relevant))
    return merge_page(page, view, entries)
