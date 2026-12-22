"""Group the complete filtered Explorer result before pagination."""

from core.pipeline.completion import track_progress


def group_pages(rows, grouping, offset, limit):
    key, label = {
        'employee': ('employee_id', 'employee'),
        'document': ('doc', 'name'),
    }[grouping]
    groups = {}
    for row in track_progress(rows, total=len(rows), stage=f'Explorer | raggruppamento per {grouping}'):
        identity = row.get(key) or None
        title = ('Dipendente non identificato' if grouping == 'employee' and identity is None
                 else row.get(label) or identity)
        group = groups.setdefault(identity, dict(key=identity, label=title, pages=0, review_pages=0))
        group['pages'] += 1
        group['review_pages'] += row['state'] == 'REVIEW_REQUIRED'
    ordered = sorted(groups.values(), key=lambda group: (group['label'].casefold(), group['key'] or ''))
    return ordered[offset:offset + limit], len(ordered)
