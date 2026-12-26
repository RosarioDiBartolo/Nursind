"""Audit a small selection against immutable Workspace and local PDFs. No OCR, AI or edits."""

import argparse
import json
import logging
from pathlib import Path
import sqlite3

import cv2

from _bootstrap import bootstrap

bootstrap()

from core.drive.logging_utils import setup_logging
from core.punch_coverage.audit import audit


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs", type=Path, default=Path("runs"))
    parser.add_argument(
        "--sample", required=True, type=Path, help="Manifest con revision e records"
    )
    parser.add_argument(
        "--reference",
        type=Path,
        help="Riferimento opzionale di regressione, valutato solo dopo il rilevamento",
    )
    parser.add_argument("--indices", help="Indici del campione separati da virgola, massimo 64")
    parser.add_argument(
        "--out", type=Path, required=True, help="Nuovo file JSON sotto <runs>/diagnostics"
    )
    parser.add_argument("--verbose", "-v", action="store_true")
    parser.add_argument("--json", action="store_true", help="Report completo su stdout")
    args = parser.parse_args(argv)
    setup_logging(args.verbose)
    cv2.setNumThreads(1)
    try:
        indices = {int(i) for i in args.indices.split(",")} if args.indices is not None else None
        result = audit(args.runs, args.sample, indices, args.out, args.reference)
    except (ValueError, KeyError, TypeError, OSError, sqlite3.Error) as exc:
        logging.getLogger(__name__).error(
            "Copertura shadow fallita | %s | controllare campione, revisione e percorso di uscita",
            type(exc).__name__,
        )
        return 1
    print(
        json.dumps(result, ensure_ascii=True)
        if args.json
        else f"Shadow {result['status']} | {result['counts']} | {args.out}"
    )
    return {"success": 0, "partial": 2, "failed": 1}[result["status"]]


if __name__ == "__main__":
    raise SystemExit(main())
