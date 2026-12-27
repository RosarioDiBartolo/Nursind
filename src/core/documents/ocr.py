from __future__ import annotations

import csv
from contextlib import ExitStack
from copy import deepcopy
from functools import lru_cache
from io import BytesIO, StringIO
import math
import logging
import os
import re
from pathlib import Path
import shutil
import subprocess

from core.documents.ocr_options import OcrOptions
from core.documents.ocr_profile import measure, profile_call, profile_page, page_details, count_page
from core.documents.ocr_image import clean_raster, deskew, restore_boxes, likely_sideways, require_opencv
from core.documents.ocr_regions import raster_is_blank, recover_period_cell, header_period
from core.documents.ocr_structure import evidence, rotation_improves, cleaning_improves, sideways_clock_evidence
from core.documents.ocr_orientation import sideways_candidates, confident_rotation
from core.documents.ocr_region_policy import has_ink
from core.documents.ocr_table import recover_table_regions
from core.documents.movement_cells import mark_blank_date_cells, recover_movement_columns
from core.pipeline.progress import progress_operation
from core.pdf import group_words_into_lines
from core.parsing import parse_day_header
from PIL import ImageOps


logger = logging.getLogger(__name__)


class OcrError(RuntimeError):
    """An OCR dependency or page failed; never silently accept partial documents."""


def _run_tesseract(arguments: list[str], options: OcrOptions, png: bytes | None = None) -> str:
    try:
        result = subprocess.run(
            arguments,
            capture_output=True,
            input=png,
            timeout=options.timeout_seconds,
            check=False,
            env={**os.environ, "OMP_THREAD_LIMIT": "1"},
            creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
        )
    except FileNotFoundError as exc:
        raise OcrError("ocr_unavailable: install Tesseract or set ocr.executable") from exc
    except subprocess.TimeoutExpired as exc:
        raise OcrError(f"ocr_timeout: exceeded {options.timeout_seconds}s") from exc
    if result.returncode:
        raise OcrError(f"ocr_failed: exit status {result.returncode}")
    return result.stdout.decode('utf-8', 'replace')


@lru_cache(maxsize=8)
def check_tesseract(options: OcrOptions) -> str:
    if options.auto_orient or options.deskew or options.preprocess:
        try:
            require_opencv()
        except ImportError as exc:
            raise OcrError('ocr_preprocess_unavailable: install opencv-python-headless') from exc
    executable = shutil.which(options.executable)
    if executable is None and options.executable == "tesseract" and os.name == "nt":
        candidate = (
            Path(os.environ.get("ProgramFiles", "C:/Program Files")) / "Tesseract-OCR/tesseract.exe"
        )
        if candidate.is_file():
            executable = str(candidate)
    if executable is None:
        raise OcrError("ocr_unavailable: install Tesseract and set ocr.executable or PATH")
    languages = _run_tesseract([executable, "--list-langs"], options).splitlines()
    missing = set(options.language.split("+")) - {line.strip() for line in languages}
    if missing:
        raise OcrError(f"ocr_missing_languages: {', '.join(sorted(missing))}")
    return executable


def layout_from_tsv(
    tsv: str,
    *,
    page_no: int,
    width: float,
    height: float,
    image_size: tuple[int, int],
    origin: tuple[float, float] = (0, 0),
) -> dict:
    """Convert OCR pixels to the existing PDF point coordinates and line IDs."""
    scale_x, scale_y = width / image_size[0], height / image_size[1]
    words: list[dict] = []
    reader = csv.DictReader(StringIO(tsv), delimiter="\t", quoting=csv.QUOTE_NONE)
    required = {"level", "text", "left", "top", "width", "height", "conf"}
    if not required.issubset(reader.fieldnames or []):
        raise OcrError("ocr_invalid_output: missing TSV columns")
    for row in reader:
        if row["level"] != "5" or not (row["text"] or "").strip():
            continue
        x, y = float(row["left"]), float(row["top"])
        w, h = float(row["width"]), float(row["height"])
        words.append(
            {
                "text": row["text"].strip(),
                "word_index": len(words),
                "x0": round(origin[0] + x * scale_x, 3),
                "y0": round(origin[1] + y * scale_y, 3),
                "x1": round(origin[0] + (x + w) * scale_x, 3),
                "y1": round(origin[1] + (y + h) * scale_y, 3),
                "confidence": float(row["conf"]),
            }
        )
    return {
        "page_no": page_no,
        "width": round(width, 3),
        "height": round(height, 3),
        "words": words,
        "lines": group_words_into_lines(words, page_index=page_no, y_tolerance=3.0),
    }


def check_ocr(options):
    if options.engine == 'tesseract':
        check_tesseract(options)
    else:
        try:
            import rapidocr  # noqa: F401
            import onnxruntime
            if options.gpu and 'CUDAExecutionProvider' not in onnxruntime.get_available_providers():
                raise OcrError('RapidOCR CUDA provider unavailable; set ocr.gpu=false')
        except ImportError as exc:
            if not options.fallback:
                raise OcrError('RapidOCR or ONNX Runtime unavailable') from exc
            check_tesseract(options)


def recognize_page(page, options: OcrOptions) -> dict:
    with profile_page(page.page_number):
        return _recognize_with_fallback(page, options)


def _recognize_with_fallback(page, options):
    from dataclasses import replace
    try:
        return _recognize_page(page, options)
    except OcrError:
        if options.engine != 'rapidocr' or not options.fallback:
            raise
        logger.warning('RapidOCR page %s failed; retrying with Tesseract', page.page_number)
        result = _recognize_page(page, replace(options, engine='tesseract'))
        result['ocr_fallback'] = True
        page_details(fallback=True)
        return result


def _recognize_page(page, options: OcrOptions, *, benchmark_angle=None) -> dict:
    """Only isolated benchmarks may bypass automatic orientation."""
    if benchmark_angle is not None and benchmark_angle not in (0, 90, 180, 270):
        raise ValueError("Invalid benchmark angle")
    executable = check_tesseract(options) if options.engine == 'tesseract' else None
    dpi = options.dpi
    while math.ceil(page.width * dpi / 72) * math.ceil(page.height * dpi / 72) > options.max_pixels:
        dpi -= 1
        if dpi < 1:
            raise OcrError(f"ocr_page_too_large: page {page.page_number}")
    page_details(render_dpi=dpi, requested_dpi=options.dpi)
    with ExitStack() as stack, progress_operation(f'OCR | page {page.page_number}', quiet=True) as progress:
        with measure("rasterization"):
            raw = stack.enter_context(page.to_image(resolution=dpi, force_mediabox=True, antialias=True).original)
        origin = (float(page.bbox[0]), float(page.bbox[1]))
        errors = []

        def recognize(raster, width, height, *, start=origin, psm=options.psm, alphabet='',
                      render_dpi=dpi, purpose='primary', orientation_ccw=0, region=None):
            with profile_call(options.engine, purpose, raster.size, dpi=render_dpi,
                              orientation_ccw=orientation_ccw, region=region):
                if options.engine == 'rapidocr':
                    from core.documents.rapid_ocr import recognize
                    return recognize(raster, options, page_no=page.page_number, width=width,
                                     height=height, origin=start)
                with measure('png_encode'):
                    buffer = BytesIO()
                    raster.save(buffer, format='PNG')
                args = [executable, 'stdin', 'stdout', '-l', options.language,
                        '--dpi', str(render_dpi), '--psm', str(psm)]
                if alphabet:
                    args.extend(['-c', f'tessedit_char_whitelist={alphabet}'])
                with measure('tesseract_subprocess'):
                    tsv = _run_tesseract(args+['tsv'], options, buffer.getvalue())
                with measure('layout_conversion'):
                    return layout_from_tsv(tsv, page_no=page.page_number, width=width, height=height,
                                           image_size=raster.size, origin=start)

        def oriented(angle):
            with measure("preprocessing"):
                raster = raw if not angle else stack.enter_context(raw.rotate(angle, expand=True))
                prepared, inverse, skew = deskew(raster) if options.deskew else (raster, None, 0)
            if prepared is not raster:
                stack.enter_context(prepared)
            width, height = (page.height, page.width) if angle in (90,270) else (page.width,page.height)
            progress.set_activity(f'full-page OCR, orientation {angle}')
            result = recognize(prepared, width, height, purpose="orientation_full" if angle else "primary", orientation_ccw=angle)
            return prepared, inverse, skew, result

        decisions = []
        page_details(orientation_revision="attendance-columns-v3", orientation_decisions=decisions)

        def evaluate(base, candidate, angle, stage, predicate=rotation_improves):
            metrics = evidence(candidate)
            accepted = predicate(base, metrics)
            decisions.append(dict(angle=angle, stage=stage, base=base, candidate=metrics,
                                  reason="accepted" if accepted else "insufficient_structure_or_gain"
                                  if not rotation_improves(base, metrics) else "low_confidence"))
            return accepted

        attempted=set()
        full_trials={}

        def try_rotations(base, angles):
            for candidate_angle in angles:
                if candidate_angle in attempted:
                    continue
                attempted.add(candidate_angle)
                try:
                    progress.set_activity(f'orientation preview {candidate_angle}')
                    with ExitStack() as preview_stack:
                        with measure("orientation_prepare"):
                            rotated = preview_stack.enter_context(raw.rotate(candidate_angle, expand=True))
                            factor = min(1., 1800/max(rotated.size))
                            preview = preview_stack.enter_context(rotated.resize(tuple(max(1, round(v*factor)) for v in rotated.size)))
                        width,height=(page.height,page.width) if candidate_angle in (90,270) else (page.width,page.height)
                        preview_dpi=max(72,round(dpi*factor))
                        trial=recognize(preview,width,height,render_dpi=preview_dpi,purpose="orientation_preview", orientation_ccw=candidate_angle)
                    if not evaluate(base, trial, candidate_angle, "preview"):
                        continue
                    trial_full = full_trials.pop(candidate_angle,None)
                    candidate_image, candidate_inverse, candidate_skew, candidate = trial_full if trial_full is not None else oriented(candidate_angle)
                except OcrError as exc:
                    errors.append(type(exc).__name__)
                    continue
                if evaluate(base, candidate, candidate_angle, "full"):
                    return candidate_image,candidate_inverse,candidate_skew,candidate,candidate_angle
                candidate_image.close()
            return None

        # Strong raster-sideways evidence makes an upright full-page attempt wasteful.
        # A preview must demonstrate the printed attendance geometry before the full pass.
        selected=None
        strategy=getattr(options,'orientation_strategy','legacy')
        page_details(orientation_strategy=strategy,pdf_rotation=getattr(page,'rotation',None),
                     orientation_direct_attempted=False,orientation_direct_accepted=False,orientation_fallback=False)
        with measure("orientation_analysis"):
            sideways = benchmark_angle is None and options.auto_orient and likely_sideways(raw)
            candidates,reason,strong = sideways_candidates(raw) if sideways and strategy=='adaptive' else ((90,270),'legacy_preview' if sideways else 'upright_first',False)
        page_details(orientation_candidates=list(candidates) if sideways else [0,90,270,180],
                     orientation_reason=reason)
        if benchmark_angle is not None:
            page_details(orientation_reason="forced", orientation_candidates=[benchmark_angle])
            selected = (*oriented(benchmark_angle), benchmark_angle)
        elif sideways:
            with measure("orientation_retries"):
                empty=evidence({'words':[],'lines':[]})
                if strong:
                    candidate_angle=candidates[0]
                    page_details(orientation_direct_attempted=True)
                    try:
                        trial=oriented(candidate_angle)
                        if evaluate(empty, trial[-1], candidate_angle, "direct", confident_rotation):
                            selected=(*trial,candidate_angle)
                            page_details(orientation_direct_accepted=True)
                        else:
                            # Reuse the full result if the legacy preview later
                            # confirms it; never run the identical full pass twice.
                            full_trials[candidate_angle]=trial
                    except OcrError as exc:
                        errors.append(type(exc).__name__)
                if not selected:
                    if strategy=='adaptive':
                        page_details(orientation_fallback=True)
                    selected=try_rotations(empty, (90,270))
        if selected:
            image,inverse,skew,layout,angle=selected
        else:
            image,inverse,skew,layout=oriented(0)
            angle=0
            if not layout['words'] and raster_is_blank(raw):
                page_details(selected_orientation_ccw=0, raster_blank=True)
                return {**layout,'raster_blank':True,'ocr_engine':layout.get('ocr_engine',options.engine)}
            base=evidence(layout)
            blockers = []
            if not options.auto_orient:
                blockers.append("disabled")
            if base["days"] >= 6 and not sideways_clock_evidence(base):
                blockers.append("sufficient_days")
            if 0 < len(layout["words"]) < 25:
                blockers.append("sparse_words")
            if base["median"] >= 75 and not sideways_clock_evidence(base):
                blockers.append("high_median")
            page_details(upright_evidence=base, retry_blockers=blockers)
            if not blockers:
                with measure("orientation_retries"):
                    if strategy=='adaptive':
                        page_details(orientation_fallback=True)
                    selected=try_rotations(base,(90,270,180))
                if selected:
                    if image is not raw:
                        image.close()
                    image,inverse,skew,layout,angle=selected
        base=evidence(layout)
        if options.preprocess and base['median'] < 65 and (base['days'] < 12 or not base['labels']) and len(layout['words']) >= 25:
            progress.set_activity('adaptive denoise / full-page retry')
            try:
                with ExitStack() as cleanup:
                    with measure("preprocessing"):
                        cleaned = cleanup.enter_context(clean_raster(image))
                    candidate = recognize(cleaned, layout['width'], layout['height'], purpose="preprocess_retry", orientation_ccw=angle)
                if cleaning_improves(base, evidence(candidate)):
                    layout = candidate
                    layout['ocr_preprocessed'] = True
            except OcrError as exc:
                errors.append(type(exc).__name__)

        sx, sy = layout['width']/image.width, layout['height']/image.height
        selective = getattr(options,'region_strategy','legacy')=='adaptive'
        page_details(region_strategy='adaptive' if selective else 'legacy')
        region_cache={}

        def recognize_strip(strip, scale_x, scale_y, alphabet):
            progress.set_activity('movement column retry')
            return recognize(strip, strip.width/scale_x, strip.height/scale_y, start=(0,0),
                             alphabet=alphabet, purpose="movement_region", orientation_ccw=angle)['words']

        def recognize_cell(crop, box, border):
            progress.set_activity('isolated period cell retry')
            return recognize(crop,crop.width*sx,crop.height*sy,psm=7,
                             start=(origin[0]+(box[0]-border)*sx,origin[1]+(box[1]-border)*sy), purpose="period_region", orientation_ccw=angle,
                             region={"space": "oriented_raster_pixels", "bbox": list(box)})

        def pixel_region(box):
            x0,y0,x1,y1 = box
            return (max(0,round((x0-origin[0])/sx)),max(0,round((y0-origin[1])/sy)),
                    min(image.width,round((x1-origin[0])/sx)),min(image.height,round((y1-origin[1])/sy)))

        def read_region(box, psm, alphabet, rules):
            pixel_box = pixel_region(box)
            if pixel_box[2]-pixel_box[0]<8 or pixel_box[3]-pixel_box[1]<8:
                return {'words':[], 'lines':[]}
            # RapidOCR does not use Tesseract PSM/whitelists. Only identical
            # crop geometry and preprocessing are equivalent in that engine.
            key=(pixel_box, bool(options.preprocess and rules),
                 (psm,alphabet) if options.engine=='tesseract' else None)
            if selective and key in region_cache:
                count_page('regional_cache_hits')
                return deepcopy(region_cache[key])
            progress.set_activity('attendance region retry')
            try:
                with image.crop(pixel_box) as cropped:
                    border=10
                    start=(origin[0]+(pixel_box[0]-border)*sx, origin[1]+(pixel_box[1]-border)*sy)
                    if options.preprocess:
                        with ExitStack() as cleanup:
                            with measure("preprocessing"):
                                cleaned = cleanup.enter_context(clean_raster(cropped,remove_rules=rules))
                                padded = cleanup.enter_context(ImageOps.expand(cleaned,border=border,fill='white'))
                            result = recognize(padded,padded.width*sx,padded.height*sy,start=start,psm=psm,alphabet=alphabet,purpose="table_region", orientation_ccw=angle,
                                               region={"space": "oriented_raster_pixels", "bbox": list(pixel_box)})
                    else:
                        with ImageOps.expand(cropped,border=border,fill='white') as padded:
                            result = recognize(padded,padded.width*sx,padded.height*sy,start=start,psm=psm,alphabet=alphabet,purpose="table_region", orientation_ccw=angle,
                                               region={"space": "oriented_raster_pixels", "bbox": list(pixel_box)})
                if selective:
                    region_cache[key]=deepcopy(result)
                return result
            except OcrError as exc:
                errors.append(type(exc).__name__)
                return {'words':[], 'lines':[]}

        try:
            with measure("movement_recovery"):
                if selective:
                    recover_movement_columns(image, layout, recognize_strip,selective=True)
                else:
                    recover_movement_columns(image, layout, recognize_strip)
                mark_blank_date_cells(image, layout)
        except OcrError as exc:
            errors.append(type(exc).__name__)
        explicit = re.findall(r'\b[EU]\d{2}[:.]\d{2}\b', ' '.join(w['text'] for w in layout['words']),re.I)
        if options.region_ocr:
            with measure("table_recovery"):
                if selective:
                    layout = recover_table_regions(layout,read_region,has_ink=lambda box:has_ink(image,pixel_region(box)))
                else:
                    layout = recover_table_regions(layout, read_region)
        upper = [line for line in layout['lines'] if line['y0'] < layout['height']*.15]
        if (_attendance_rows(layout) >= 3 or len(explicit) >= 6) and not header_period(upper):
            try:
                with measure("period_recovery"):
                    layout = recover_period_cell(image, layout, recognize_cell)
            except OcrError as exc:
                errors.append(type(exc).__name__)
        with measure("postprocessing"):
            if angle:
                layout['rotation_ccw'] = angle
            if skew:
                layout['ocr_deskew_degrees'] = skew
                restore_boxes(layout, image.size, inverse, origin)
        page_details(selected_orientation_ccw=angle, deskew_degrees=skew, optional_failures=len(errors))
        if errors:
            layout['ocr_optional_failures'] = len(errors)
            logger.warning('OCR page %s: %s optional retries failed; usable primary layout retained',page.page_number,len(errors))
        progress.finish(status='partial' if errors else 'success',details=f'rotation={angle} deskew={skew} words={len(layout["words"])} optional_failures={len(errors)}')
        layout.setdefault('ocr_engine', options.engine)
        if not layout['words'] and not raster_is_blank(raw):
            raise OcrError('ocr_empty_page')
        return layout


def _attendance_rows(layout: dict) -> int:
    return len({day[0] for line in layout["lines"] if (day := parse_day_header(line["text"]))})
