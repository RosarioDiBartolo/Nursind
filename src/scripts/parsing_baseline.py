"""Measure Parsed coverage and review exclusions without changing artifacts."""
from _bootstrap import bootstrap
bootstrap()

import argparse
from pathlib import Path

from core.drive.logging_utils import setup_logging
from core.semantic.cli import add_scope, add_json_option, print_result
from core.tools.parsing_baseline import audit_run


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    add_scope(parser)
    add_json_option(parser)
    parser.add_argument('--out', type=Path, required=True)
    parser.add_argument('--verbose', '-v', action='store_true')
    args = parser.parse_args()
    setup_logging(args.verbose)
    try:
        result = audit_run(args.run, args.lot, args.out)
    except (ValueError, OSError) as exc:
        print_result(dict(status='failed', error=str(exc)), str(exc), full_json=args.json)
        return 1
    total = result['total']
    summary = (f"stato={result['status']} | pagine={total['pages']} | "
               f"chiavi AI={total['ai_complete_keys']} | "
               f"recall riferimento={total['reference_recall_pct']}% | "
               f"mancanti={total['missing_keys']} | "
               f"pagine zero-eventi non escluse={total['zero_event_reference_not_excluded']} | "
               f"esclusioni con eventi AI={total['excluded_pages_with_ai_events']} | "
               f"report={result['report']}")
    print_result(result, summary, full_json=args.json)
    return int(result['status'] != 'success')


if __name__ == '__main__':
    raise SystemExit(main())
