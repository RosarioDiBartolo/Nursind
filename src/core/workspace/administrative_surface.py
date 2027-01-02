"""Verify the ink on one explicitly scoped, native administrative sheet in memory."""
from collections import Counter
from hashlib import sha256
from math import ceil, floor
import re

from core.events.extraction.saved_frame import valid_frame
from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation


def _require(ok, reason):
    if not ok:
        raise ValueError(reason)


def _trace(page, layout):
    import pymupdf as fitz

    width, height = layout["width"], layout["height"]
    _require(page.rect == fitz.Rect(0, 0, width, height) and page.cropbox == page.mediabox
             and not page.first_annot and not page.first_widget and not page.get_links()
             and not page.get_image_info(), "page_frame")
    matrix = page.rotation_matrix
    traces, draws = page.get_texttrace(), page.get_drawings()
    words = layout["words"]
    grouped = [[] for _ in words]
    glyphs = []
    for run in traces:
        _require(run["type"] == 0 and not run.get("layer") and run["opacity"] == 1
                 and run["wmode"] == 0 and not any(run["color"])
                 and fitz.Point(*run["dir"]) * matrix - fitz.Point(0, 0) * matrix == fitz.Point(1, 0),
                 "text_style")
        for code, gid, _, box in run["chars"]:
            _require(gid > 0 and 0 < code <= 0x10ffff and code != 0xfffd, "invalid_glyph")
            char = chr(code)
            if char == " ":
                continue
            _require(char.isprintable() and not char.isspace(), "unmapped_character")
            rect = fitz.Rect(box) * matrix
            _require(not rect.is_empty and page.rect.contains(rect), "glyph_frame")
            x, y = (rect.x0 + rect.x1) / 2, (rect.y0 + rect.y1) / 2
            hits = [i for i, word in enumerate(words)
                    if word["x0"] - .05 <= x <= word["x1"] + .05
                    and word["y0"] - .05 <= y <= word["y1"] + .05]
            _require(len(hits) == 1, "glyph_anchor")
            grouped[hits[0]].append((x, char))
            glyphs.append(tuple(rect))
    for word, cells in zip(words, grouped, strict=True):
        _require(cells and len({x for x, _ in cells}) == len(cells)
                 and "".join(v for _, v in sorted(cells)) == word["text"], "glyph_text")

    rules = []
    for path in draws:
        rect = path["rect"] * matrix
        _require(not path.get("layer") and page.rect.contains(rect), "drawing_frame")
        if path["type"] == "f":
            _require(path["fill_opacity"] == 1 and all(v == 1 for v in path["fill"])
                     and all(item[0] in ("re", "l") for item in path["items"]), "background")
            continue
        _require(path["type"] == "s" and path["stroke_opacity"] == 1 and not any(path["color"])
                 and 0 < path["width"] <= 1.2 and len(path["items"]) == 1
                 and path["items"][0][0] == "l" and not rect.height
                 and rect.width >= width / 2, "drawing")
        rules.append(tuple(rect))
    return glyphs, rules, len(traces), len(draws)


def _raster(page, expected):
    import pypdfium2.raw as raw

    objects = list(page.get_objects(max_depth=1))
    text, path = raw.FPDF_PAGEOBJ_TEXT, raw.FPDF_PAGEOBJ_PATH
    _require(Counter(o.type for o in objects) == Counter(dict(zip((text, path), expected, strict=True))),
             "object_counts")

    def paint():
        bitmap = page.render(scale=2, grayscale=True)
        try:
            return bitmap.to_numpy().copy()
        finally:
            bitmap.close()

    full = paint()
    frames = []
    # The PDFium document is a private, disposable byte stream. Never save it.
    for kind in (path, text):
        for obj in objects:
            _require(raw.FPDFPageObj_SetIsActive(obj, obj.type == kind), "object_visibility")
        frames.append(paint())
    return full, *frames


def _check_pixels(layout, glyphs, rules, full, residual, ink):
    import numpy as np

    def area(rect, pad=0):
        left, top, right, bottom = rect
        return (slice(max(0, floor(2 * (top - pad))), ceil(2 * (bottom + pad))),
                slice(max(0, floor(2 * (left - pad))), ceil(2 * (right + pad))))

    _require(full.shape == residual.shape == ink.shape
             == (ceil(layout["height"] * 2), ceil(layout["width"] * 2)), "pixel_frame")
    _require(not (full > ink).any() and not (full > residual).any(), "occlusion")
    delta = full < residual
    _require(all(delta[area(glyph)].any() for glyph in glyphs), "glyph_ink")
    outside = np.ones_like(delta)
    for w in layout["words"]:
        outside[area((w["x0"], w["y0"], w["x1"], w["y1"]), 1.5)] = False
    _require(not delta[outside].any(), "ink_outside_words")
    outside.fill(True)
    for rect in rules:
        outside[area(rect, 1)] = False
    _require(not (residual[outside] != 255).any(), "unexplained_ink")


def inspect_surface(key, layout, *, authorized, scope_pin, read_pdf):
    """Check one sheet. A missing scope never triggers a read."""
    with progress_operation("Administrative sheets | single surface", total=1, interval=10, quiet=True) as op:
        receipt = _inspect(key, layout, authorized, scope_pin, read_pdf)
        op.advance()
        return receipt


def _inspect(key, layout, authorized, scope_pin, read_pdf):
    import pymupdf as fitz
    import pypdfium2 as pdfium

    _require(re.fullmatch(r"[a-f0-9]{64}-[1-9][0-9]*", key) and key in authorized
             and fingerprint(authorized) == scope_pin and fingerprint(layout) == authorized[key]
             and valid_frame(layout) and str(layout["page_no"]) == key[65:]
             and not layout.get("rotation_ccw") and not layout.get("ocr_deskew_degrees")
             and layout.get("method") != "ocr"
             and all(w.get("confidence") is None for w in layout["words"]), "surface_scope")
    data = read_pdf(key)
    _require(isinstance(data, bytes) and sha256(data).hexdigest() == key[:64], "pdf_identity")
    number = int(key[65:]) - 1
    with fitz.open(stream=data, filetype="pdf") as doc:
        _require(not doc.needs_pass and not doc.is_repaired and number < len(doc)
                 and not doc.get_ocgs(), "pdf_container")
        page = doc[number]
        rotation = page.rotation
        glyphs, rules, texts, paths = _trace(page, layout)
    other = pdfium.PdfDocument(data)
    try:
        page = other[number]
        _require(page.get_size() == (layout["width"], layout["height"])
                 and page.get_rotation() == rotation
                 and page.get_cropbox() == page.get_mediabox(), "render_frame")
        full, residual, ink = _raster(page, (texts, paths))
        _check_pixels(layout, glyphs, rules, full, residual, ink)
    finally:
        other.close()
    _require(fingerprint(authorized) == scope_pin and fingerprint(layout) == authorized[key],
             "surface_drift")
    return dict(key=key, layout=authorized[key], glyphs=len(glyphs), paths=paths,
                frames=[sha256(frame).hexdigest() for frame in (full, residual, ink)])


def inspect_batch(layouts, *, authorized, scope_pin, read_pdf):
    """Require the complete sealed selection, even when resuming a replay."""
    with progress_operation("Administrative sheets | surface inventory", total=len(layouts), interval=10) as op:
        _require(authorized and fingerprint(authorized) == scope_pin
                 and authorized == {k: fingerprint(layout) for k, layout in layouts.items()}, "surface_scope")
        receipts = {}
        for key in sorted(authorized):
            receipts[key] = _inspect(key, layouts[key], authorized, scope_pin, read_pdf)
            op.advance()
        _require(fingerprint(authorized) == scope_pin
                 and authorized == {k: fingerprint(layout) for k, layout in layouts.items()}, "surface_drift")
        op.finish(details=f"RAM | verified={len(receipts)}")
        return receipts
