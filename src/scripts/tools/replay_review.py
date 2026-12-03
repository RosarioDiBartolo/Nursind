"""Replay a lot's review queue without modifying operational outputs."""
import argparse
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from core.tools.review_replay import replay_review

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lot", required=True)
    parser.add_argument("--out", required=True)
    args = parser.parse_args()
    print(json.dumps(replay_review(args.lot, args.out), ensure_ascii=False, indent=2))

if __name__ == "__main__":
    main()
