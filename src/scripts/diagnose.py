"""Report aggregate run/lot quality and optionally compare immutable generations."""
import argparse
from pathlib import Path

from _bootstrap import bootstrap
bootstrap()

from core.drive.logging_utils import setup_logging
from core.semantic.cli import add_scope, add_json_option, print_result
from core.semantic.run_diagnostic import diagnose


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    add_scope(parser)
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
