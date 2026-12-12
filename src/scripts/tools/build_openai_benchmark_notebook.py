"""Rebuild the self-contained OpenAI CPU Colab notebook from shared core modules."""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from core.drive.logging_utils import setup_logging
from core.integration.benchmark_notebook import build_notebook


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument('--out', type=Path, default=Path('notebooks/Nursind_OpenAI_Benchmark_CPU.ipynb'))
    args = cli.parse_args()
    setup_logging(False)
    build_notebook(args.out)
    print(f'Notebook CPU pronto: {args.out}')


if __name__ == '__main__':
    main()
