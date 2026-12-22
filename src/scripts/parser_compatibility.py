"""Dry-run an explicit parser compatibility fixture; never writes Workspace."""
import argparse
import json
from pathlib import Path
from _bootstrap import bootstrap
bootstrap()

from core.semantic.parser_compatibility import plan_document, SELECTORS
from core.events.extraction.versioning import current_parser, parser_config
from core.pipeline.fingerprints import fingerprint


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('bundle', type=Path, nargs='?', help='JSON containing patch, prior/current, manifest, doc, payload, row and input_dir')
    parser.add_argument('--describe-current', action='store_true', help='Print exact current parser/config fingerprint and registered selectors, without a run')
    parser.add_argument('--max-unmatched-examples-per-file', type=int, default=5)
    args = parser.parse_args(argv)
    if args.describe_current:
        if args.bundle:
            parser.error('Choose one of bundle or --describe-current')
        descriptor = current_parser()
        config = parser_config(args.max_unmatched_examples_per_file)
        print(json.dumps({**descriptor, 'config':config, 'parser_fingerprint':fingerprint([descriptor,config]),
                          'selectors':sorted(SELECTORS)}, indent=2))
        return 0
    if not args.bundle:
        parser.error('Specify a JSON bundle or --describe-current')
    bundle = json.loads(args.bundle.read_text(encoding='utf-8-sig'))
    print(json.dumps(plan_document(**bundle), ensure_ascii=False, indent=2))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
