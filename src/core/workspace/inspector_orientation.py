"""Read-only registration of frozen word boxes against the exact displayed PDF."""
import hashlib
from math import ceil

import pymupdf

from core.documents.pdf_sources import PDFSources


def display_angle(workspace_path, digest, number, layout):
    """Only for rendering. No OCR, changes to historical receipts or write permissions."""
    from core.workspace.orientation_binding import allowed, native, raster

    try:
        path = PDFSources(workspace_path.parent / 'sources').path(digest)
        if not path.is_file() or path.is_symlink():
            return None
        data = path.read_bytes()
        if hashlib.sha256(data).hexdigest() != digest:
            return None
        with pymupdf.open(stream=data, filetype='pdf') as pdf:
            if not 1 <= number <= len(pdf):
                return None
            page = pdf[number - 1]
            angles = allowed(layout, page)
            if len(angles) < 2:
                return None
            evidence = native(layout, page, angles)
            if evidence['status'] == 'NATIVE_EXACT_BINDING':
                return evidence['rotation_ccw']
            if sum((w.get('confidence') or 0) >= 85 for w in layout['words']) < 24:
                return None
            # Bound the matcher's 1.7x grayscale render before allocating the bitmap.
            if ceil(page.rect.width * 1.7) * ceil(page.rect.height * 1.7) > 25_000_000:
                return None
            # The raster matcher returns an angle only for strong, distributed,
            # unambiguous support against the other dimensionally possible angles.
            return raster(layout, page, angles)['proposed_rotation_ccw']
    except (OSError, RuntimeError, ValueError, TypeError, KeyError, IndexError):
        return None
