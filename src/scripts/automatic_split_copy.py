"""Validate independent split evidence against the full workspace. Copy only."""
import argparse
import json
import logging
from pathlib import Path

from _bootstrap import bootstrap
bootstrap()
from core.drive.io_json import write_json
from core.drive.logging_utils import setup_logging
from core.pipeline.progress import progress_operation
from core.workspace.automatic_split_copy import exercise
from core.workspace.automatic_split_proof import RULE
from core.workspace.documentary_additions import sealed

logger = logging.getLogger(__name__)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('workspace', 'request', 'output'):
        parser.add_argument('--' + name, type=Path, required=True)
    parser.add_argument('--verbose', action='store_true')
    parser.add_argument('--json', action='store_true')
    args = parser.parse_args(argv)
    setup_logging(args.verbose)
    try:
        with progress_operation('Automatic split | copy only | documents', total=1) as progress:
            request = json.loads(args.request.read_bytes())
            args.output.mkdir(parents=True, exist_ok=False)
            path = args.output / 'result.json'
            try:
                result = exercise(args.workspace, request, progress, args.output)
                code = 0
            except ValueError as exc:
                reason = str(exc) if str(exc).replace('_', '').isalnum() and len(str(exc)) < 60 else 'invalid_input'
                logger.warning('Automatic split | HOLD | %s', reason)
                result = dict(status='HOLD', reason=reason, simulated_added=0)
                code = 2
            result = sealed(dict(result, rule=RULE, request=request.get('digest'), revision=request.get('revision'),
                                 live_writes=0, added=0))
            write_json(str(path), result)
            progress.advance()
            progress.finish(status='partial' if code else 'success',
                            details=f"{result['status']} held={int(code == 2)} live_writes=0 report={path}")
    except Exception as exc:
        logger.error('Automatic split | failed=1 live_writes=0 | %s', type(exc).__name__)
        result, code = dict(status='FAILED', reason=type(exc).__name__), 1
    print(json.dumps(result) if args.json else
          f"{result['status']} {result.get('reason', '')} live_writes=0 output={args.output}")
    return code


if __name__ == '__main__':
    raise SystemExit(main())
