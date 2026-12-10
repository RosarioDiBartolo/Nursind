"""Common CLI arguments and stderr logging for artifact-only semantic stages."""
import argparse
import json
from pathlib import Path

from core.drive.logging_utils import setup_logging


def add_json_option(parser):
    parser.add_argument('--json', action='store_true',
                        help='Stampa il risultato JSON completo su stdout')


def print_result(result, summary, *, full_json=False):
    """Use explicit, bounded summaries; never serialize a whole result by default."""
    print(json.dumps(result, ensure_ascii=True) if full_json else summary)


def artifact_command(description, action, argv=None):
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument('--artifacts', type=Path, required=True)
    parser.add_argument('--verbose', '-v', action='store_true')
    add_json_option(parser)
    args = parser.parse_args(argv)
    setup_logging(args.verbose)
    result = action(args.artifacts)
    stage = result['stage']
    path = args.artifacts / stage / 'run_manifest.json'
    documents = (f" | documenti={len(result['document_hashes'])}"
                 if 'document_hashes' in result else '')
    print_result(result, f"{stage} | pubblicato | generazione={result['generation']}"
                 f"{documents} | manifest={path}", full_json=args.json)
