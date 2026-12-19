from __future__ import annotations

import argparse
import logging
from pathlib import Path
from collections.abc import Callable

from core.config import PipelineConfig, load_lot_config, load_pipeline_config
from core.drive.logging_utils import setup_logging
from core.run_manifest import select_lots
from core.pipeline.progress import progress_operation

logger = logging.getLogger(__name__)


def add_config_scope(parser):
    scope = parser.add_mutually_exclusive_group(required=True)
    scope.add_argument('--run', type=Path, help='Blocco operativo')
    scope.add_argument('--config', type=Path, help='Configurazione esplicita di un esperimento autonomo')
    parser.add_argument('--lot', help='Percorso lotto relativo al blocco')


def resolve_config(args):
    if args.config:
        if args.lot:
            raise ValueError('--lot richiede --run')
        return load_pipeline_config(args.config)
    if not args.lot:
        raise ValueError('--run richiede --lot')
    root, = select_lots(args.run, args.lot).values()
    return load_lot_config(root.parent)


def parse_script_args(description: str) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=description)
    add_config_scope(parser)
    parser.add_argument('--verbose', '-v', action='store_true')
    return parser.parse_args()


def run_script(description: str, action: Callable[[PipelineConfig, bool], None]) -> int:
    args = parse_script_args(description)
    setup_logging(args.verbose)
    try:
        config = resolve_config(args)
        with progress_operation(f'{description} | {config.base_output_dir}') as progress:
            action(config, bool(args.verbose))
            progress.finish(details=f'output={config.base_output_dir}')
    except Exception as exc:
        logger.error('%s', exc)
        return 1
    return 0
