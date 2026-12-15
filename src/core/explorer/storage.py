"""Read-only, size-bounded cache for Inspector documents."""
from collections import OrderedDict
from threading import RLock

from core.drive.io_json import load_json
from core.pipeline.fingerprints import fingerprint, file_digest
from core.semantic.models import validate_document
from core.semantic.publication import generation, _read_document


def file_version(path):
    try:
        stat = path.stat()
        return (stat.st_mtime_ns, stat.st_ctime_ns, stat.st_size, stat.st_ino)
    except FileNotFoundError:
        return None


class DocumentCache:
    """Budget in bytes of serialized input. Callers hold the lot lock during a load."""
    def __init__(self, budget=96 * 1024**2):
        self.budget = budget
        self.entries = OrderedDict()
        self.size = 0
        self.lock = RLock()

    def _get(self, path, digest, load):
        stamp = file_version(path)
        if stamp is None:
            raise FileNotFoundError(path)
        key = path, digest, stamp
        with self.lock:
            if key in self.entries:
                self.entries.move_to_end(key)
                return self.entries[key]
        value = load()
        if file_version(path) != stamp:
            raise ValueError("Document changed during read")
        with self.lock:
            if stamp[2] <= self.budget and key not in self.entries:
                while self.size + stamp[2] > self.budget:
                    old, _ = self.entries.popitem(last=False)
                    self.size -= old[2][2]
                self.entries[key] = value
                self.size += stamp[2]
        return value

    def layout(self, path):
        return self._get(path, None, lambda: load_json(str(path)))

    def document(self, root, stage, key, info):
        folder = generation(root, stage, info)
        name = 'docs/' + fingerprint(key) + '.json'
        path = folder / name
        expected = info['document_hashes'][key]

        def load():
            if expected:
                return _read_document(folder, key, expected)
            # Historical receipts bind serialized bytes, not canonical object hashes.
            if file_digest(path) != info['files'][name]:
                raise ValueError("Historical document checksum mismatch")
            doc = validate_document(load_json(str(path)))
            if doc['document_id'] != key:
                raise ValueError("Historical document identity mismatch")
            return doc

        return self._get(path, expected or info['files'][name], load)

    def page(self, root, stage, key, ref, info):
        doc = self.document(root, stage, key, info)
        for page in doc['pages']:
            if page['page_ref'] == ref:
                return page
        raise ValueError("Missing canonical page")
