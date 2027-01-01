"""Bounded, reusable local PP-OCRv6 Medium recognition and canonical coordinate conversion."""
import atexit
from io import BytesIO
import multiprocessing as mp
import re
import os
import math
from threading import Thread
from time import monotonic
import logging

from core.pdf import group_words_into_lines
from core.documents.ocr_profile import measure, call_details

logger = logging.getLogger(__name__)
MODEL = 'PP-OCRv6-medium'
INPUT_PROFILE = 'extract_documents_raster_v1'
_worker = None


def make_engine(gpu, threads, inter_op_threads=1):
    from rapidocr import EngineType, LangDet, LangRec, ModelType, OCRVersion, RapidOCR
    from core.documents.offline_sources import require_local_models

    paths = require_local_models()
    model = RapidOCR(params={
        'Global.use_cls': False, 'Global.max_side_len': 3000, 'Global.text_score': .3,
        'Global.return_word_box': True, 'Global.log_level': 'error',
        'Det.engine_type': EngineType.ONNXRUNTIME, 'Det.lang_type': LangDet.CH,
        'Det.model_type': ModelType.MEDIUM, 'Det.ocr_version': OCRVersion.PPOCRV6,
        'Rec.engine_type': EngineType.ONNXRUNTIME, 'Rec.lang_type': LangRec.CH,
        'Rec.model_type': ModelType.MEDIUM, 'Rec.ocr_version': OCRVersion.PPOCRV6,
        'Det.model_path': str(paths['det']), 'Rec.model_path': str(paths['rec']),
        'EngineConfig.onnxruntime.use_cuda': gpu,
        'EngineConfig.onnxruntime.intra_op_num_threads': threads,
        'EngineConfig.onnxruntime.inter_op_num_threads': inter_op_threads,
    })
    expected = 'CUDAExecutionProvider' if gpu else 'CPUExecutionProvider'
    for component in (model._load_det_model(), model._load_rec_model()):
        session = component.session.session
        if session.get_providers()[:1] != [expected]:
            raise RuntimeError(f'{MODEL} requires {expected}')
        session.disable_fallback()
    return model


def readings(result):
    if result.boxes is None or result.txts is None:
        return []
    output = []
    for i, (text, polygon, score) in enumerate(zip(result.txts, result.boxes, result.scores)):
        # Preserve punctuation in dates and clocks: the recognition region is
        # authoritative when the optional word segmentation splits punctuation.
        words = result.word_results[i] if result.word_results and i < len(result.word_results) else None
        if words and all(v[0] for v in words):
            grouped = []
            offset = 0
            for token in text.split():
                pieces, content = [], ''
                while offset < len(words) and len(content) < len(token):
                    value, conf, box = words[offset]
                    offset += 1
                    content += value.replace(' ', '')
                    pieces.append((float(conf), box))
                if content != token or not pieces:
                    break
                points = [p for _, box in pieces for p in box]
                xs, ys = zip(*points)
                bounds = [[min(xs),min(ys)],[max(xs),min(ys)],[max(xs),max(ys)],[min(xs),max(ys)]]
                grouped.append((token, bounds, min(v[0] for v in pieces)))
            else:
                if offset == len(words):
                    output.extend(grouped)
                    continue
        output.append((text, polygon.tolist() if hasattr(polygon, 'tolist') else polygon, float(score)))
    return output


def _serve(connection, gpu, threads, inter_op_threads=1):
    import numpy as np
    from PIL import Image
    from contextlib import contextmanager

    @contextmanager
    def timed(name):
        start = monotonic()
        try:
            yield
        finally:
            timings[name] = monotonic() - start

    details = {}
    try:
        engine = None
        while True:
            request = connection.recv_bytes()
            if not request:
                break
            timings = {}
            cold = engine is None
            details = {'ocr_model': MODEL, 'ocr_input_profile': INPUT_PROFILE,
                       'cold_model': cold, 'ocr_worker_pid': os.getpid(), 'worker_phases': timings}
            if cold:
                with timed('model_init'):
                    engine = make_engine(gpu, threads, inter_op_threads)
            with timed('png_decode'):
                with Image.open(BytesIO(request)) as img:
                    pixels = np.asarray(img.convert('RGB'))[:, :, ::-1].copy()
            with timed('inference'):
                prediction = engine(pixels, use_cls=False)
            # RapidOCR exposes detection/classification/recognition stage timings
            # (not exclusive ONNX kernel times). Empty outputs may omit all three.
            elapsed = getattr(prediction, 'elapse_list', None)
            details['engine_stages_seconds'] = {name: float(value) if isinstance(value, (int, float)) and math.isfinite(value) and value >= 0 else None
                for name, value in zip(('detection', 'classification', 'recognition'), elapsed if isinstance(elapsed, (list, tuple)) and len(elapsed) == 3 else (None, None, None))}
            # Classification is disabled in this production engine.
            details['engine_stages_seconds']['classification'] = None
            with timed('reading_conversion'):
                result = readings(prediction)
            connection.send(('ok', result, details))
    except EOFError:
        pass
    except Exception as exc:
        try:
            connection.send(('error', type(exc).__name__, details))
        except (OSError, EOFError):
            pass
    finally:
        connection.close()


def close_worker():
    global _worker
    if _worker is not None:
        _, process, conn = _worker
        conn.close()
        if process.is_alive():
            process.terminate()
        process.join(timeout=5)
        _worker = None


atexit.register(close_worker)


def send_request(conn, data, *, started, timeout, page_no):
    """The Windows pipe may block if the spawned worker stalls during startup."""
    errors = []
    def send():
        try:
            conn.send_bytes(data)
        except (OSError, EOFError) as exc:
            errors.append(exc)
    sender = Thread(target=send, daemon=True)
    sender.start()
    while sender.is_alive():
        remaining = timeout - (monotonic() - started)
        if remaining <= 0:
            from core.documents.ocr import OcrError
            raise OcrError('rapidocr_timeout')
        sender.join(timeout=min(remaining, 15))
        if sender.is_alive():
            logger.info('RapidOCR | page=%s | waiting for worker request | elapsed=%.1fs', page_no, monotonic()-started)
    if errors:
        raise errors[0]


def recognize(raster, options, *, page_no, width, height, origin):
    global _worker
    from core.documents.ocr import OcrError
    key = (options.gpu, options.threads, getattr(options,'inter_op_threads',1))
    if _worker is None or _worker[0] != key or not _worker[1].is_alive():
        with measure('worker_start'):
            close_worker()
            ctx = mp.get_context('spawn')
            parent, child = ctx.Pipe()
            process = ctx.Process(target=_serve, args=(child, *key), daemon=True)
            process.start()
            child.close()
            _worker = key, process, parent
    _, process, conn = _worker
    compression = getattr(options,'png_compression',6)
    call_details(ocr_worker_pid=process.pid,requested_provider='cuda' if options.gpu else 'cpu',
                 intra_op_threads=options.threads,inter_op_threads=key[2],png_compression=compression)
    with measure('png_encode'):
        buffer = BytesIO()
        # Lossless compression is a transport trade-off; no raster pixels change.
        raster.save(buffer, format='PNG', compress_level=compression)
        data = buffer.getvalue()
    call_details(request_bytes=len(data))
    started = monotonic()
    try:
        with measure('request_send'):
            send_request(conn, data, started=started, timeout=options.timeout_seconds, page_no=page_no)
        with measure('response_wait'):
            remaining = max(0, options.timeout_seconds - (monotonic() - started))
            while not conn.poll(min(remaining, 15)):
                remaining = options.timeout_seconds - (monotonic() - started)
                if remaining <= 0:
                    raise OcrError('rapidocr_timeout')
                logger.info('RapidOCR | page=%s | waiting for inference | elapsed=%.1fs', page_no, monotonic()-started)
        with measure('response_receive'):
            status, result, details = conn.recv()
        call_details(**details)
        if status != 'ok':
            raise OcrError('rapidocr_failed: ' + result)
        if details.get('ocr_model') != MODEL or details.get('ocr_input_profile') != INPUT_PROFILE:
            raise OcrError('rapidocr_failed: unexpected worker model or input profile')
    except (OSError, EOFError, OcrError) as exc:
        if str(exc) == 'rapidocr_timeout':
            log = logger.warning if options.fallback else logger.error
            log('RapidOCR | model=%s page=%d | timeout=%ss elapsed=%.1fs | fallback=%s',
                MODEL, page_no, options.timeout_seconds, monotonic()-started, options.fallback)
        close_worker()
        raise OcrError(str(exc) if isinstance(exc, OcrError) else 'rapidocr_transport_failed') from exc
    with measure('layout_conversion'):
        return layout_from_readings(result, page_no=page_no, width=width, height=height,
                                    image_size=raster.size, origin=origin)


def layout_from_readings(items, *, page_no, width, height, image_size, origin=(0, 0)):
    sx, sy = width/image_size[0], height/image_size[1]
    words = []
    for text, box, confidence in items:
        if not text.strip():
            continue
        xs, ys = zip(*box)
        words.append(dict(text=text.strip(), word_index=len(words),
                          x0=round(origin[0]+min(xs)*sx, 3), y0=round(origin[1]+min(ys)*sy, 3),
                          x1=round(origin[0]+max(xs)*sx, 3), y1=round(origin[1]+max(ys)*sy, 3),
                          confidence=round(float(confidence)*100, 3)))
    words = join_split_clocks(words)
    return dict(page_no=page_no, width=width, height=height, words=words,
                lines=group_words_into_lines(words, page_index=page_no, y_tolerance=3.0),
                ocr_engine=MODEL)


def join_split_clocks(words):
    """Deduplicate an overlapping separator emitted by adjacent detection regions.

    Require a complete valid clock and overlapping, same-line boxes: two unrelated
    numbers must never become an inferred punch. Keep the union and weakest score.
    """
    result = []
    for word in sorted(words, key=lambda w: w['x0']):
        left = next((w for w in reversed(result) if
                     re.fullmatch(r'[EU]?\s*\d{1,2}:', w['text'], re.I)
                     and w['x0'] < word['x0'] <= w['x1'] < word['x1']
                     and min(w['y1'],word['y1'])-max(w['y0'],word['y0']) >=
                     .7*max(w['y1']-w['y0'],word['y1']-word['y0'])), None) if re.fullmatch(r':\d{2}', word['text']) else None
        if left is not None:
            clock = re.search(r'(\d{1,2}):(\d{2})$', left['text']+word['text'][1:])
            if clock and ((int(clock[1]) < 24 and int(clock[2]) < 60) or clock[0] == "24:00"):
                left.update(text=left['text']+word['text'][1:], x1=word['x1'],
                            y0=min(left['y0'],word['y0']), y1=max(left['y1'],word['y1']),
                            confidence=min(left['confidence'],word['confidence']),
                            ocr_source='overlapping_clock_regions')
                continue
        result.append(word)
    result.sort(key=lambda w: w['word_index'])
    for i, word in enumerate(result):
        word['word_index'] = i
    return result
