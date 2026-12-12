"""Rebuild the OpenAI CPU benchmark notebook for Colab or local Jupyter."""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from core.drive.logging_utils import setup_logging
from core.integration.benchmark_notebook import build_notebook


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument('--out', type=Path)
    cli.add_argument('--local', action='store_true', help='Notebook Jupyter locale, senza Colab/Drive')
    args = cli.parse_args()
    setup_logging(False)
    destination = args.out or Path('notebooks/Nursind_OpenAI_Benchmark_' +
                                   ('Local' if args.local else 'CPU') + '.ipynb')
    build_notebook(destination, local=args.local)
    print(f'Notebook CPU pronto: {destination}')


if __name__ == '__main__':
    main()
