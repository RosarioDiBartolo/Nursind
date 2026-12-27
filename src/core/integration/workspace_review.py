"""Preview AI review policy against a single Workspace revision."""
from collections import defaultdict
from dataclasses import dataclass

from core.integration.review_page_identity import physical_page
from core.pipeline.progress import progress_operation

DEFAULT_EXCLUDED_KINDS = ('cover', 'summary', 'metadata')


def select_review(workspace, lots, *, expected=None, refs=(), group_by='none', group=None, filters=None):
    revision = workspace.pages(lots, limit=1, expected=expected)['revision']
    policy = dict(filters or {}, state=['REVIEW_REQUIRED'], recovery_eligible=['1'])
    if refs:
        policy['page_ref'] = list(refs)
    else:
        policy['exclude_page_kind'] = DEFAULT_EXCLUDED_KINDS
    result = workspace.prepare_page_selection(lots, expected=revision, filters=policy,
                                              group_by=group_by, group=group)
    if refs and set(refs) != {row['page_ref'] for row in result['assignments']}:
        raise ValueError('Pagine richieste assenti o non ammissibili')
    return result


@dataclass(frozen=True)
class LotSelection:
    workspace: object
    lot: str
    revision: int
    assignments: tuple

    def check(self):
        self.workspace.pages(self.lot, expected=self.revision, limit=1)


def registered_workspace(roots):
    """Resolve a consistent Workspace scope, or return None for historical lots."""
    from core.drive.scan.inventory import location
    from core.workspace.store import Workspace

    registered = {}
    for name, root in roots.items():
        path, lot = location(root)
        workspace = Workspace(path)
        if path.is_file() and workspace.has_lot(lot):
            registered[name] = (workspace, lot)
    if not registered:
        return None
    paths = {ws.path for ws, _ in registered.values()}
    if len(registered) != len(roots) or len(paths) != 1:
        raise ValueError('La selezione richiede lotti registrati nello stesso Workspace')
    return next(iter(registered.values()))[0], {name: lot for name, (_, lot) in registered.items()}


def managed_selections(roots, *, expected=None, refs=(), criteria=None):
    registered = registered_workspace(roots)
    if registered is None:
        if expected is not None or criteria:
            raise ValueError('La selezione richiede un Workspace registrato')
        return {}
    workspace, lots = registered
    selection = select_review(workspace, list(lots.values()), expected=expected, refs=refs, **(criteria or {}))
    grouped = defaultdict(list)
    for row in selection['assignments']:
        grouped[row['lot']].append(row)
    return {name: LotSelection(workspace, lot, selection['revision'], tuple(grouped[lot]))
            for name, lot in lots.items()}


def _counts(assignments):
    verified = [row for row in assignments if row['source_digest'] and row['original_page'] > 0]
    unique = len({physical_page(row) for row in verified})
    return dict(candidates=len(assignments), known_physical_pages=unique,
                known_duplicates=len(verified) - unique, unverified=len(assignments) - len(verified))


def preview_review(workspace, lots, *, expected=None, assigned=(), refs=(), group_by='none', group=None, filters=None):
    lots = tuple(dict.fromkeys(lots))
    with progress_operation(f'Review anteprima | {workspace.path} | lotti={len(lots)}') as progress:
        progress.set_activity('lettura stati e revisione SQLite')
        baseline = workspace.pages(lots, limit=1, expected=expected)
        revision = baseline['revision']
        progress.phase('Review anteprima | selezione candidati e identità fisiche')
        progress.set_activity('lettura indice pagine SQLite')
        selected = select_review(workspace, lots, expected=revision, refs=refs,
                                 group_by=group_by, group=group, filters=filters)
        progress.phase('Review anteprima | conteggi per lotto', total=len(lots))
        by_lot = defaultdict(list)
        for row in selected['assignments']:
            by_lot[row['lot']].append(row)
        assigned = set(assigned)
        previously_assigned = {(lot, ref) for lot, ref, _ in assigned}
        summary = {}
        for lot in lots:
            scope = workspace.pages(lot, limit=1, expected=revision)['summary']
            counts = _counts(by_lot[lot])
            current = sum((lot, row['page_ref'], row['page_revision']) in assigned for row in by_lot[lot])
            previous = sum((lot, row['page_ref']) in previously_assigned
                           and (lot, row['page_ref'], row['page_revision']) not in assigned for row in by_lot[lot])
            summary[lot] = dict(counts, non_review_state=scope['pages'] - scope['functional_review_pages'],
                                **{('filtered_review_pages' if refs or group or filters else 'excluded_page_kind'):
                                   scope['functional_review_pages'] - counts['candidates']},
                                assigned=current, prior_assignment=previous, pending=counts['candidates'] - current)
            progress.advance()
        totals = _counts(selected['assignments'])
        progress.finish(details=f'revisione={revision} | candidati={totals["candidates"]} | '
                                f'identità mancanti={totals["unverified"]} | output=stdout')
        return dict(revision=revision, lots=summary, **totals,
                    assigned=sum(item['assigned'] for item in summary.values()))


def preview_run(run, lots=None, *, expected=None, refs=(), criteria=None):
    from pathlib import Path
    from core.integration.distributed import _assigned, _batches
    from core.run_manifest import select_lots

    run = Path(run).resolve()
    with progress_operation(f'Review anteprima | {run} | assegnazioni distribuite') as progress:
        roots = select_lots(run, lots)
        if refs and len(roots) != 1:
            raise ValueError('--page richiede un solo lotto')
        selections = managed_selections(roots, expected=expected, refs=refs, criteria=criteria)
        if not selections:
            raise ValueError('Nessun Workspace registrato per la run')
        progress.set_activity('lettura manifest batch esistenti')
        assigned = [(selections[name].lot, ref, rev) for name, root in roots.items()
                    for _, ref, rev in _assigned(run, root, name, _batches(root), observations=None)]
        first = next(iter(selections.values()))
        return preview_review(first.workspace, [s.lot for s in selections.values()],
                              expected=first.revision, assigned=assigned, refs=refs, **(criteria or {}))
