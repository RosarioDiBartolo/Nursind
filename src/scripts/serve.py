"""Run the official backend directly from a checkout."""
from _bootstrap import bootstrap

bootstrap()

from api.cli import main  # noqa: E402

if __name__ == "__main__":
    import sys
    raise SystemExit(main(["serve", *sys.argv[1:]]))
