"""Read an existing OCR cell without running the text detector a second time."""
from time import monotonic

from PIL import Image, ImageOps


def source_box(layout, page, bbox):
    """Invert the stored CCW rotation before rendering the source PDF crop."""
    import pymupdf
    angle = layout.get('rotation_ccw', 0)
    if angle not in (0, 90, 180, 270):
        raise ValueError('unsupported_rotation')
    w, h = page.rect.width, page.rect.height
    ow, oh = (h, w) if angle in (90, 270) else (w, h)
    if abs(layout['width'] / ow - 1) > .015 or abs(layout['height'] / oh - 1) > .015:
        raise ValueError('incompatible_page_geometry')
    x0, y0, x1, y1 = bbox
    x0, x1 = x0 * ow / layout['width'], x1 * ow / layout['width']
    y0, y1 = y0 * oh / layout['height'], y1 * oh / layout['height']
    if not (0 <= x0 < x1 <= ow and 0 <= y0 < y1 <= oh):
        raise ValueError('invalid_cell_geometry')
    pad = max((y1-y0)*.15, 1)
    x0, y0, x1, y1 = max(0, x0-pad), max(0, y0-pad), min(ow, x1+pad), min(oh, y1+pad)
    coords = {0: (x0,y0,x1,y1), 90: (w-y1,x0,w-y0,x1),
              180: (w-x1,h-y1,w-x0,h-y0), 270: (y0,h-x1,y1,h-x0)}[angle]
    return pymupdf.Rect(*coords), angle


class CellReader:
    def __init__(self):
        self.engine = None
        self.engine_error = None

    def _engine(self):
        if self.engine_error is not None:
            raise RuntimeError(self.engine_error)
        if self.engine is None:
            from core.documents.offline_sources import require_local_models
            from core.documents.rapid_ocr import make_engine
            try:
                require_local_models()
                self.engine = make_engine(False, 1, 1)
            except (RuntimeError, OSError, ImportError) as exc:
                self.engine_error = type(exc).__name__
                raise RuntimeError(self.engine_error) from exc
        return self.engine

    def __call__(self, page, layout, bbox):
        import numpy as np
        import pymupdf
        clip, angle = source_box(layout, page, bbox)
        if clip.width * clip.height > 10000:
            raise ValueError('oversized_cell_geometry')
        outputs = []
        for variant, dpi in (('raw', 300), ('contrast', 450)):
            start = monotonic()
            pix = page.get_pixmap(matrix=pymupdf.Matrix(dpi/72, dpi/72), clip=clip, alpha=False)
            with Image.frombytes('RGB', (pix.width, pix.height), pix.samples) as raw:
                image = raw.rotate(angle, expand=True) if angle else raw.copy()
            with image:
                if variant == 'contrast':
                    with image.convert('L') as gray, ImageOps.autocontrast(gray, cutoff=1) as adjusted:
                        processed = adjusted.convert('RGB')
                else:
                    processed = image.copy()
            with processed, ImageOps.expand(processed, border=12, fill='white') as padded:
                result = self._engine()(np.asarray(padded)[:, :, ::-1].copy(), use_det=False,
                                        use_cls=False, use_rec=True, return_word_box=False)
            texts = list(result.txts) if result.txts is not None else []
            scores = list(result.scores) if result.scores is not None else []
            outputs.append(dict(variant=variant, dpi=dpi, text=texts[0] if len(texts)==1 else '',
                                score=float(scores[0]) if len(scores)==1 else 0,
                                seconds=round(monotonic()-start, 4)))
        return outputs
