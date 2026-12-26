"""M4 immutable shadow bundle and one-page lookup; no production writes."""

import argparse
import json
from pathlib import Path

from core.punch_coverage.integration.bridge import build_generation, publish_generation, lookup


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs", type=Path, default=Path("runs"))
    commands = parser.add_subparsers(dest="command", required=True)
    build = commands.add_parser("seal")
    build.add_argument("--sample", type=Path, required=True)
    build.add_argument("--baseline", type=Path, required=True)
    build.add_argument("--coordinator-run", type=Path)
    get = commands.add_parser("get")
    get.add_argument("--enabled", action="store_true")
    get.add_argument("--generation")
    get.add_argument("--revision", type=int, required=True)
    get.add_argument("--lot", required=True)
    get.add_argument("--ref", required=True)
    args = parser.parse_args(argv)
    if args.command == "seal":
        data = build_generation(args.runs, args.sample, args.baseline, args.coordinator_run)
        publish_generation(args.runs, data)
        print(
            json.dumps(
                dict(
                    generation=data["id"],
                    revision=data["revision"],
                    count=len(data["pages"]),
                    diagnostic_only=True,
                )
            )
        )
    else:
        print(
            json.dumps(
                lookup(
                    args.runs,
                    enabled=args.enabled,
                    generation=args.generation,
                    lot=args.lot,
                    ref=args.ref,
                    expected_revision=args.revision,
                ),
                ensure_ascii=False,
            )
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
