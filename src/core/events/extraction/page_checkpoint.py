"""Content-addressed, atomic checkpoints for final page analysis."""
from functools import lru_cache
from pathlib import Path
from datetime import date
from core.drive.io_json import load_json, write_json
from core.pipeline.fingerprints import fingerprint, code_digest


@lru_cache(maxsize=1)
def _version():
    root = Path(__file__).resolve().parents[2]
    return code_digest(root.rglob("*.py"))


class PageCheckpoint:
    def __init__(self, directory, document, context, source_path, max_examples):
        self.root = None if directory is None else Path(directory) / fingerprint(
            [_version(), date.today().year, document, context, str(source_path), max_examples])
        self.reused = 0

    def load(self, page_no):
        if self.root is None:
            return None
        try:
            item = load_json(str(self.root / f"{page_no}.json"))
            data = item["data"]
            if item["sha256"] != fingerprint(data) or data["page"]["page_no"] != page_no:
                return None
            self.reused += 1
            return data
        except (OSError, ValueError, KeyError, TypeError):
            return None

    def save(self, page_no, data):
        if self.root is not None:
            write_json(str(self.root / f"{page_no}.json"), {"data": data, "sha256": fingerprint(data)})
