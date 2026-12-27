"""Create temporary rev-bound audit snapshot; never overwrite or remove existing data."""
import argparse
import json
from pathlib import Path
from _bootstrap import bootstrap
bootstrap()
from core.drive.logging_utils import setup_logging
from core.tools.audit_snapshot import create_snapshot

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--revision',type=int,required=True)
    p.add_argument('--seal-id',required=True)
    p.add_argument('--exclusive-confirmed',action='store_true')
    p.add_argument('--json',action='store_true')
    a=p.parse_args()
    setup_logging(verbose=False)
    if not a.exclusive_confirmed:p.error('stop and verify exact original census worker first')
    r=create_snapshot(Path(__file__).resolve().parents[2],a.revision,a.seal_id)
    print(json.dumps(r) if a.json else f"Snapshot {r['status']} revision={r['revision']} | {r['receipt_files']} receipts | {r['path']}")

if __name__=='__main__':main()
