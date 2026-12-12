"""Assess source identity and coordinate validity without deciding semantic truth."""
from core.semantic.anchors import geometry

LAYOUT = 'upright_layout_normalized_top_left'
PDF = 'pdf_rendered_normalized_top_left'


def spatial_reconciler(views):
    """Return a read-only assessor; hash each verified layout at most once."""
    revisions = {}

    def assess(item):
        ref = item['page_ref']
        view = views.get(ref)
        changed = not view or item.get('revision') != view.get('revision')
        saved = item.get('spatial_anchor') or {}
        source = 'MISSING'
        if view:
            page = view['page']
            previous, current = item.get('source_digest'), page.get('source_digest')
            different_id = (item.get('source_file_id') and
                            item['source_file_id'] != page.get('source_file_id'))
            if page.get('source_mismatch') or different_id:
                source = 'CHANGED'
            elif previous and current:
                source = 'VERIFIED' if previous == current else 'CHANGED'
            else:
                source = 'UNVERIFIED'
        if source == 'MISSING':
            spatial = 'PAGE_MISSING'
        elif source == 'CHANGED':
            spatial = 'SOURCE_CHANGED'
        elif source == 'UNVERIFIED' and changed:
            spatial = 'SOURCE_UNVERIFIED'
        elif not (saved.get('boxes') or saved.get('point')):
            spatial = 'UNANCHORED'
        elif saved.get('coordinate_space', LAYOUT) == PDF:
            spatial = 'VALID' if source == 'VERIFIED' else 'SOURCE_UNVERIFIED'
        elif saved.get('coordinate_space', LAYOUT) != LAYOUT:
            spatial = 'UNSUPPORTED_SPACE'
        else:
            if ref not in revisions:
                revisions[ref] = geometry(view.get('spatial_context') or {})['layout_revision']
            revision = revisions[ref]
            spatial = ('LAYOUT_UNAVAILABLE' if not revision else
                       'VALID' if saved.get('layout_revision') == revision else 'LAYOUT_CHANGED')
        return {'source_status': source, 'spatial_status': spatial, 'context_changed': changed}

    return assess
