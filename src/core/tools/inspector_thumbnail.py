"""Private bounded thumbnail cache; never render an entire source PDF."""
from functools import lru_cache
from threading import RLock
import fitz

from core.pipeline.fingerprints import file_digest, fingerprint
from core.drive.fs_utils import atomic_output
from core.tools.inspector_pdf import SourcePDFError, remote_pdf_id


@lru_cache(maxsize=256)
def _digest(path, size, mtime_ns, ctime_ns):
    return file_digest(path)


class ThumbnailCache:
    def __init__(self, root, max_bytes=256*1024*1024):
        self.root, self.max_bytes = root, max_bytes
        self.lock = RLock()

    def get(self, payload, local, remote, page, width):
        if type(page) is not int or page<1 or width not in (160,320,640,1280):
            raise SourcePDFError('invalid_thumbnail',400)
        expected=payload.get('extraction',{}).get('source_sha256')
        if local is not None:
            stat=local.stat()
            digest=_digest(local,stat.st_size,stat.st_mtime_ns,stat.st_ctime_ns)
            if expected and expected!=digest:
                raise SourcePDFError('source_pdf_hash_mismatch',409)
        else:
            if not remote_pdf_id(payload.get('source',{})):
                raise SourcePDFError('source_pdf_unavailable',404)
            digest=expected
        # A legacy remote PDF without a content hash must be fetched and verified
        # anew; do not persist a thumbnail for it.
        cacheable=bool(digest)
        key=fingerprint(['thumbnail-png-v1',digest,page,width])
        dest=self.root/(key+'.png')
        with self.lock:
            if cacheable and dest.is_file():
                dest.touch()
                return dest.read_bytes()
            path=local if local is not None else remote.get(payload)
            try:
                with fitz.open(path) as doc:
                    if page>len(doc):
                        raise SourcePDFError('page_unavailable',404)
                    pg=doc[page-1]
                    # Bound both dimensions, including abnormally tall pages.
                    scale=width/max(pg.rect.width,pg.rect.height,1)
                    data=pg.get_pixmap(matrix=fitz.Matrix(scale,scale),
                        colorspace=fitz.csRGB,alpha=False).tobytes('png')
            except (RuntimeError, ValueError):
                raise SourcePDFError('thumbnail_render_failed',422) from None
            if cacheable:
                self.root.mkdir(parents=True,exist_ok=True)
                with atomic_output(dest,'wb') as stream:
                    stream.write(data)
                entries=[(p.stat(),p) for p in self.root.glob('*.png')]
                total=sum(st.st_size for st,_ in entries)
                for st,p in sorted(entries,key=lambda item:item[0].st_mtime_ns):
                    if total<=self.max_bytes:
                        break
                    p.unlink(missing_ok=True)
                    total-=st.st_size
            return data
