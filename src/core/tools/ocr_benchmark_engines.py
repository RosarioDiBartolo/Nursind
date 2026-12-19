"""Local OCR variants, clock candidates, and timing for page benchmarks."""

from dataclasses import replace
import re
from statistics import median
from time import monotonic

from core.documents.ocr import recognize_page
from core.documents.ocr_options import OcrOptions

_CLOCK = re.compile(r'(?<!\d)([01]?\d|2[0-4])[:,.]([0-5]\d)(?!\d)')


def _candidates(text, box, confidence):
    return [{'time': f'{int(m[1]):02}:{m[2]}', 'bbox': box, 'confidence': round(confidence, 2)}
            for m in _CLOCK.finditer(text) if m[1] != '24' or m[2] == '00']


def tesseract(page, *, adaptive, dpi):
    options = OcrOptions(enabled=True, engine="tesseract", dpi=dpi)
    if not adaptive:
        options = replace(options, auto_orient=False, deskew=False, preprocess=False, region_ocr=False)
    started = monotonic()
    layout = recognize_page(page, options)
    elapsed = monotonic() - started
    w, h = layout['width'], layout['height']
    words = layout['words']
    candidates = [c for word in words for c in _candidates(word['text'],
                  [round(word[k] / (w if k[0] == 'x' else h), 6) for k in ('x0', 'y0', 'x1', 'y1')],
                  word['confidence'])]
    return {'seconds': round(elapsed, 3), 'rotation_ccw': layout.get('rotation_ccw', 0),
            'tokens': len(words), 'median_confidence': median([w['confidence'] for w in words]) if words else None,
            'clock_candidates': candidates, 'raster_blank': layout.get('raster_blank', False),
            'region_recovery': layout.get('ocr_table_recovery'),
            'optional_failures': layout.get('ocr_optional_failures', 0)}


def rapidocr_engine(threads):
    from rapidocr import EngineType, LangDet, LangRec, ModelType, OCRVersion, RapidOCR
    return RapidOCR(params={
        'Global.use_cls': False, 'Global.max_side_len': 3000, 'Global.text_score': .3,
        'Det.engine_type': EngineType.ONNXRUNTIME, 'Det.lang_type': LangDet.CH,
        'Det.model_type': ModelType.MOBILE, 'Det.ocr_version': OCRVersion.PPOCRV5,
        'Rec.engine_type': EngineType.ONNXRUNTIME, 'Rec.lang_type': LangRec.LATIN,
        'Rec.model_type': ModelType.MOBILE, 'Rec.ocr_version': OCRVersion.PPOCRV5,
        'EngineConfig.onnxruntime.intra_op_num_threads': threads,
        'EngineConfig.onnxruntime.inter_op_num_threads': 1,
    })


def rapid(page, engine, *, dpi, rotation):
    import numpy as np
    started = monotonic()
    with page.to_image(resolution=dpi, force_mediabox=True, antialias=True).original as raw:
        with raw.rotate(rotation, expand=True) as image:
            w, h = image.size
            pixels = np.asarray(image.convert('RGB'))[:, :, ::-1].copy()
    rendered = monotonic() - started
    result = engine(pixels)
    elapsed = monotonic() - started
    candidates = []
    scores = []
    if result.boxes is not None and result.txts is not None:
        for text, box, score in zip(result.txts, result.boxes, result.scores):
            scores.append(float(score) * 100)
            bounds = [round(float(min(box[:, 0])) / w, 6), round(float(min(box[:, 1])) / h, 6),
                      round(float(max(box[:, 0])) / w, 6), round(float(max(box[:, 1])) / h, 6)]
            candidates.extend(_candidates(text, bounds, scores[-1]))
    return {'seconds': round(elapsed, 3), 'render_seconds': round(rendered, 3), 'rotation_ccw': rotation,
            'tokens': len(scores), 'median_confidence': median(scores) if scores else None,
            'clock_candidates': candidates, 'rotation_source': 'adaptive_tesseract' if rotation else 'original_or_adaptive_upright'}
