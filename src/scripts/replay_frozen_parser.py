"""Isolated frozen OCR replay; does not publish to Workspace."""
import argparse
from pathlib import Path
from _bootstrap import bootstrap
bootstrap()
from core.workspace.global_parser_replay import run_replay

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--workspace',type=Path,default=Path('runs/.workspace.sqlite'));p.add_argument('--output',type=Path,required=True);p.add_argument('--block',choices=['Blocco 1','Blocco 2-input']);p.add_argument('--limit',type=int);a=p.parse_args();run_replay(a.workspace,a.output,a.block,a.limit)
