"""Opt-in read-only expected-punch geometry shadow report; no OCR or gap publication."""
import argparse
import json
from pathlib import Path
from _bootstrap import bootstrap
bootstrap()
from core.tools.expected_punch_shadow import run


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--workspace',required=True,type=Path)
    parser.add_argument('--selection',required=True,type=Path)
    parser.add_argument('--expected-revision',required=True,type=int)
    parser.add_argument('--out',required=True,type=Path)
    parser.add_argument('--gold',type=Path)
    parser.add_argument('--gold-sha')
    parser.add_argument('--visual-ledger',type=Path)
    parser.add_argument('--visual-ledger-sha')
    a=parser.parse_args()
    result=run(a.workspace,a.selection,a.out,revision=a.expected_revision,gold_path=a.gold,gold_sha=a.gold_sha,visual_ledger=a.visual_ledger,visual_ledger_sha=a.visual_ledger_sha)
    print(json.dumps({k:v for k,v in result.items() if k!='records'},ensure_ascii=False))
    return 0


if __name__=='__main__':raise SystemExit(main())
