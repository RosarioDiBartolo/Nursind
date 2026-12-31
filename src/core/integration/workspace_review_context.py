"""Build portable review contexts from the bound Workspace projection."""
from core.integration.service import canonical_views
from core.pipeline.completion import track_progress
from core.semantic.page_state import functional_state


def workspace_snapshot(selection):
    selection.check()
    pages, canonical = [], {}
    for row in track_progress(selection.assignments, total=len(selection.assignments),
                              stage='Review Workspace | contesti pagina'):
        ref = row['page_ref']
        detail = selection.workspace.page(selection.lot, ref)
        if detail['revision'] != selection.revision:
            raise ValueError('Workspace changed during review export')
        effective = detail['page']
        view = canonical_views([{'pages': [detail['parsed']]}])[ref]
        # READY was verified against the canonical index at this exact revision.
        # A diagnostic residual can still have a legacy functional state of REVIEW_REQUIRED.
        state = functional_state(effective)
        if (view['revision'] != row['page_revision'] or view['page'].get('source_digest') != row['source_digest']
                or int(view['page']['page_no']) != row['original_page']
                or state not in (('READY', 'REVIEW_REQUIRED') if selection.ready else ('REVIEW_REQUIRED',))):
            raise ValueError('Identità o stato della pagina cambiati durante la selezione')
        closed = {gap.get('integration_target') for gap in effective['gaps'] if gap['status'] != 'OPEN'}
        policies = dict(can_review=True, effective_state='READY' if selection.ready else 'REVIEW_REQUIRED',
                        parser_state=view['page']['quality_state'], authorization=None)
        pages.append(dict(view, review_policy=policies, review_quality=effective['quality'],
                          workspace_decisions=detail['decisions'],
                          effective_complete=False, integrated_dates={},
                          open_targets=sorted(view['targets'].keys() - closed)))
        canonical[ref] = effective
    selection.check()
    return dict(pages=pages, history=[], observations=[], workspace_revision=selection.revision), canonical
