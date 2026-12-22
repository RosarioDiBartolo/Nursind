"""Shadow-only detection of visible ink in explicitly selected OCR regions.

This produces review candidates, not OCR text or operational corrections.
Coordinates are top-left layout points; the caller must verify that the image
and word boxes refer to the same unrotated/unmirrored page before opting in.
"""
from __future__ import annotations

import cv2
import numpy as np


def _box(value, width, height):
    try:
        x0, y0, x1, y1 = map(float, value)
    except (TypeError, ValueError):
        return None
    if not (0 <= x0 < x1 <= width and 0 <= y0 < y1 <= height):
        return None
    return x0, y0, x1, y1


def _glyphs(crop):
    """Require multiple glyph-like components on one baseline, not just ink."""
    h, w = crop.shape
    if h < 12 or w < 12:
        return False
    background = float(np.median(crop))
    if background < 150:
        return False
    mask = (crop < min(180, background - 45)).astype(np.uint8)
    # Remove long straight marks: ruled borders, grid intersections, strikethrough.
    horizontal = cv2.morphologyEx(mask, cv2.MORPH_OPEN, np.ones((1, max(5, round(.65*w))), np.uint8))
    vertical = cv2.morphologyEx(mask, cv2.MORPH_OPEN, np.ones((max(5, round(.65*h)), 1), np.uint8))
    mask[horizontal.astype(bool) | vertical.astype(bool)] = 0
    # Cropped border fragments are not evidence of text inside a region.
    mask[[0, -1], :] = 0
    mask[:, [0, -1]] = 0
    _, _, stats, _ = cv2.connectedComponentsWithStats(mask, connectivity=8)
    glyphs = []
    for x, y, cw, ch, area in stats[1:]:
        if (max(4, .16*h) <= ch <= .85*h and .24 <= cw/ch <= 1.8
                and area >= max(5, .12*cw*ch) and cw >= 2):
            glyphs.append((x, y, cw, ch))
    # Short dots, dashes, and vertical bars do not pass the glyph filter above.
    # Require three separated compatible components; abstain on a single mark.
    for x, y, cw, ch in glyphs:
        peers = [(px, py, pw, ph) for px, py, pw, ph in glyphs
                 if abs((py+ph)-(y+ch)) <= max(2, .22*ch) and .65*ch <= ph <= 1.45*ch]
        if len(peers) >= 3 and max(p[0]+p[2] for p in peers)-min(p[0] for p in peers) >= 1.5*ch:
            return True
    return False


def visible_unread_regions(image, *, layout_size, regions, words, geometry_verified=False):
    """Return candidate gaps for selected boxes that contain unread ink.

    ``image`` is an 8-bit grayscale or RGB raster; ``layout_size`` is the
    corresponding page width and height in layout coordinates. ``regions``
    are selected cell boxes in that coordinate system; ``words`` are OCR
    word dictionaries. Invalid geometry abstains, and any overlapping OCR
    box vetoes the region, even if its text is low confidence.
    """
    if not geometry_verified:
        return []
    try:
        width, height = map(float, layout_size)
        array = np.asarray(image)
        if width <= 0 or height <= 0 or array.dtype != np.uint8:
            return []
        if array.ndim == 3 and array.shape[2] == 3:
            array = cv2.cvtColor(array, cv2.COLOR_RGB2GRAY)
        if array.ndim != 2 or not array.size:
            return []
        ih, iw = array.shape
        sx, sy = iw/width, ih/height
        if abs(sx/sy - 1) > .02:
            return []
        word_boxes = [_box((word['x0'], word['y0'], word['x1'], word['y1']), width, height) for word in words]
        if any(box is None for box in word_boxes):
            return []
        region_boxes = [_box(region, width, height) for region in regions]
        if any(box is None for box in region_boxes):
            return []
    except (KeyError, TypeError, ValueError, ZeroDivisionError):
        return []
    results = []
    for box in dict.fromkeys(region_boxes):
        x0,y0,x1,y1 = box
        if any(max(x0,a) < min(x1,c) and max(y0,b) < min(y1,d) for a,b,c,d in word_boxes):
            continue
        crop = array[round(y0*sy):round(y1*sy), round(x0*sx):round(x1*sx)]
        if _glyphs(crop):
            results.append({'kind': 'ocr_quality', 'reason': 'ocr_region_visible_ink_without_tokens',
                            'bbox': list(box), 'confidence': None, 'status': 'candidate'})
    return results
