"""Report aggregate run/lot quality and optionally compare immutable generations."""
import argparse
from datetime import datetime, timezone
from pathlib import Path

from _bootstrap import bootstrap
bootstrap()

from core.drive.logging_utils import setup_logging
from core.integration.workspace_review import registered_workspace
from core.pipeline.progress import progress_operation
from core.run_manifest import select_lots
from core.semantic.cli import add_json_option, add_lot_option, print_result
from core.semantic.run_diagnostic import diagnose
from core.semantic.workspace_diagnostic import diagnose_workspace
from core.workspace.store import Workspace


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run', type=Path)
    parser.add_argument('--db', type=Path, help='Workspace SQLite')
    add_lot_option(parser)
    parser.add_argument('--identities', action='store_true', help='Includi identità per le transizioni fra report Workspace')
    add_json_option(parser)
    parser.add_argument('--stage', choices=('all', 'parsed', 'effective', 'filtered'), default='all')
    compare = parser.add_mutually_exclusive_group()
    compare.add_argument('--baseline', type=Path, help='Report di diagnostica precedente')
    compare.add_argument('--previous', action='store_true', help='Confronta l’unica generazione storica completata di Parsed')
    parser.add_argument('--out', type=Path, help='Nuovo file JSON, esterno agli artifacts')
    parser.add_argument('--verbose', '-v', action='store_true')
    args = parser.parse_args(argv)
    if args.previous and args.stage != 'parsed':
        parser.error('--previous richiede --stage parsed')
    setup_logging(args.verbose)
    try:
        if bool(args.db) == bool(args.run):
            raise ValueError('Specificare --run oppure --db')
        if args.db and not args.lot:
            raise ValueError('--db richiede --lot')
        with progress_operation('Diagnostica | risoluzione sorgenti'):
            roots = select_lots(args.run, args.lot) if args.run else {}
            registered = registered_workspace(roots) if args.run else None
            scope = ((Workspace(args.db), args.lot) if args.db else
                     (registered[0], list(registered[1].values())) if registered else None)
        if scope:
            if args.previous or args.stage == 'filtered':
                raise ValueError('La diagnostica Workspace usa parsed o effective e confronta report con --baseline')
            ws, lots = scope
            if not args.out and args.db:
                raise ValueError('--db richiede --out')
            now = datetime.now(timezone.utc)
            output = (args.out or args.run / 'diagnostics' / f'workspace-{now:%Y%m%dT%H%M%S%fZ}.json').resolve()
            if (output == ws.path or output == (args.baseline.resolve() if args.baseline else None)
                    or any(output.is_relative_to(root) for root in roots.values())):
                raise ValueError('Il report deve restare fuori da DB, baseline e artefatti')
            result = diagnose_workspace(ws, lots, stage='effective' if args.stage == 'all' else args.stage,
                                        out=output, baseline=args.baseline, identities=args.identities)
            print_result(result, f'Diagnostica | revisione={result["revision"]} | pagine={result["metrics"]["pages"]}'
                         f' | report={output}', full_json=args.json)
            return 0
        if args.identities:
            raise ValueError('--identities richiede un Workspace')
        result = diagnose(args.run, args.lot, stage=args.stage, baseline=args.baseline,
                          previous=args.previous, out=args.out)
    except (ValueError, KeyError, TypeError, OSError, RuntimeError) as exc:
        print_result(dict(status='failed', error=str(exc)), f'Diagnostica fallita: {exc}', full_json=args.json)
        return 1
    summaries = []
    for stage, item in result['total'].items():
        metrics = item['metrics']
        line = f"{stage}: lotti={item['published_lots']}, non correnti={item['stale_or_pending_lots']}"
        if 'pages' in metrics:
            states = metrics['documentary_states']
            functional = metrics['functional_states']
            line += f", pagine={metrics['pages']}, chiuse={metrics['closed_pages']}"
            if functional:
                line += (f", READY={functional.get('READY', 0)}, REVIEW_REQUIRED={functional.get('REVIEW_REQUIRED', 0)}, "
                         f"BLOCKED={functional.get('BLOCKED', 0)}, EXCLUDED={functional.get('EXCLUDED', 0)}, "
                         f"CLOSED_WITH_LIMITATIONS={functional.get('CLOSED_WITH_LIMITATIONS', 0)}")
            line += (f", unrecognized={states.get('UNRECOGNIZED', 0)}, empty={states.get('EMPTY_VALID', 0)}, "
                     f"non-attendance={states.get('NON_ATTENDANCE', 0)}, gap OPEN={metrics['gap_states'].get('OPEN', 0)}, "
                     f"CONFLICTING={metrics['gap_states'].get('CONFLICTING', 0)}")
        line += f", eventi={metrics.get('ready_events', 0)}"
        if 'comparison' in item:
            diff = item['comparison']
            line += f", confrontati={item['compared_lots']}, +{diff['events_added']}/-{diff['events_removed']} eventi"
            if 'pages' in metrics:
                line += f", unrecognized->chiuse={diff['unrecognized_to_closed']}, chiuse->aperte={diff['closed_to_open']}"
        summaries.append(line)
    summary = (f"stato={result['status']} | lotti={len(result['lots'])} | errori={len(result['errors'])}\n"
               + '\n'.join(summaries) + f"\nReport: {result['report']}")
    print_result(result, summary, full_json=args.json)
    return int(result['status'] != 'success')


if __name__ == '__main__':
    raise SystemExit(main())
