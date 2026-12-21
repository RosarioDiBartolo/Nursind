"""Preview AI review policy against a single Workspace revision."""
from collections import defaultdict

from core.integration.review_page_identity import physical_page
from core.pipeline.progress import progress_operation

DEFAULT_EXCLUDED_KINDS = ('cover', 'summary', 'metadata')


def _counts(assignments):
    verified = [row for row in assignments if row['source_digest'] and row['original_page'] > 0]
    unique = len({physical_page(row) for row in verified})
    return dict(candidates=len(assignments), known_physical_pages=unique,
                known_duplicates=len(verified) - unique, unverified=len(assignments) - len(verified))


def preview_review(workspace, lots, *, expected=None):
    lots = tuple(dict.fromkeys(lots))
    with progress_operation(f'Review anteprima | {workspace.path} | lotti={len(lots)}') as progress:
        progress.set_activity('lettura stati e revisione SQLite')
        baseline = workspace.pages(lots, limit=1, expected=expected)
        revision = baseline['revision']
        progress.phase('Review anteprima | selezione candidati e identità fisiche')
        progress.set_activity('lettura indice pagine SQLite')
        selected = workspace.prepare_page_selection(
            lots, expected=revision, filters={'state': ['REVIEW_REQUIRED'],
                                              'exclude_page_kind': DEFAULT_EXCLUDED_KINDS})
        progress.phase('Review anteprima | conteggi per lotto', total=len(lots))
        by_lot = defaultdict(list)
        for row in selected['assignments']:
            by_lot[row['lot']].append(row)
        summary = {}
        for lot in lots:
            scope = workspace.pages(lot, limit=1, expected=revision)['summary']
            counts = _counts(by_lot[lot])
            summary[lot] = dict(counts, non_review_state=scope['pages'] - scope['functional_review_pages'],
                                excluded_page_kind=scope['functional_review_pages'] - counts['candidates'])
            progress.advance()
        totals = _counts(selected['assignments'])
        progress.finish(details=f'revisione={revision} | candidati={totals["candidates"]} | '
                                f'identità mancanti={totals["unverified"]} | output=stdout')
        return dict(revision=revision, lots=summary, **totals)
