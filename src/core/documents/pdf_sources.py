"""One content-addressed, verified PDF store shared across all lots."""
from pathlib import Path
import shutil
from tempfile import NamedTemporaryFile

import fitz

from core.drive.fs_utils import atomic_output
from core.pipeline.fingerprints import file_digest


def runs_root(artifacts):
    root = Path(artifacts).resolve()
    for parent in root.parents:
        if parent.name == 'runs':
            return parent
    for parent in reversed(root.parents):
        if (parent / '.workspace.sqlite').is_file():
            return parent
    return root.parent


def source_store(artifacts):
    return PDFSources(runs_root(artifacts) / 'sources')


class PDFSources:
    def __init__(self, root):
        self.root = Path(root).resolve()

    def path(self, digest):
        if not isinstance(digest, str) or len(digest) != 64 or any(c not in '0123456789abcdef' for c in digest):
            raise ValueError('Invalid PDF identity')
        return self.root / (digest + '.pdf')

    def resolve(self, digest):
        path = self.path(digest)
        if path.is_file() and not path.is_symlink() and file_digest(path) == digest:
            return path
        return None

    def publish(self, stream, *, expected=None):
        """Validate complete PDF bytes and atomically publish by content identity."""
        self.root.mkdir(parents=True, exist_ok=True)
        with NamedTemporaryFile(dir=self.root, suffix='.tmp', delete=False) as temp:
            staged = Path(temp.name)
            try:
                shutil.copyfileobj(stream, temp, length=1024 * 1024)
                temp.flush()
            except BaseException:
                temp.close()
                staged.unlink(missing_ok=True)
                raise
        try:
            digest = file_digest(staged)
            if expected is not None and digest != expected:
                raise ValueError('source_pdf_hash_mismatch')
            with fitz.open(staged, filetype='pdf') as pdf:
                if not pdf.is_pdf or pdf.is_repaired or pdf.needs_pass or pdf.page_count < 1:
                    raise ValueError('source_not_valid_pdf')
            if not self.resolve(digest):
                with staged.open('rb') as src, atomic_output(self.path(digest), 'wb') as dst:
                    shutil.copyfileobj(src, dst, length=1024 * 1024)
            return digest, self.path(digest)
        finally:
            staged.unlink(missing_ok=True)

    def publish_file(self, path, *, expected=None):
        with Path(path).open('rb') as stream:
            return self.publish(stream, expected=expected)

    def publish_bytes(self, data, *, expected=None):
        from io import BytesIO
        return self.publish(BytesIO(data), expected=expected)

