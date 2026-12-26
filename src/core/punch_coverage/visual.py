"""Find text-like residuals without requiring a grid, parser rows or any OCR words."""

from math import sqrt

import cv2
import numpy as np
import pymupdf

from core.punch_coverage.contract import Evidence

DPI = 180
MAX_PIXELS = 12_000_000


def render(path, identity):
    with pymupdf.open(path) as pdf:
        if not 1 <= identity.page_no <= len(pdf):
            raise ValueError("invalid_page")
        page = pdf[identity.page_no - 1]
        width, height = page.rect.width, page.rect.height
        if identity.rotation_ccw in (90, 270):
            width, height = height, width
        if abs(width - identity.width) > 1 or abs(height - identity.height) > 1:
            raise ValueError("frame_mismatch")
        dpi = min(DPI, int(72 * sqrt((MAX_PIXELS * 0.99) / (width * height))))
        if dpi < 72 or (width * dpi / 72 + 1) * (height * dpi / 72 + 1) > MAX_PIXELS:
            raise ValueError("render_budget")
        pix = page.get_pixmap(dpi=dpi, colorspace=pymupdf.csGRAY, alpha=False)
        gray = np.frombuffer(pix.samples, np.uint8).reshape(pix.height, pix.width)
        return (
            np.ascontiguousarray(np.rot90(gray, identity.rotation_ccw // 90)),
            not page.get_contents() and page.first_annot is None and page.first_widget is None,
            dpi,
        )


def glyph_mask(gray):
    h, w = gray.shape
    ink = cv2.adaptiveThreshold(
        gray, 255, cv2.ADAPTIVE_THRESH_GAUSSIAN_C, cv2.THRESH_BINARY_INV, 31, 16
    )
    for kernel in ((max(45, w // 20), 1), (1, max(45, h // 20))):
        lines = cv2.morphologyEx(
            ink, cv2.MORPH_OPEN, cv2.getStructuringElement(cv2.MORPH_RECT, kernel)
        )
        ink = cv2.subtract(ink, lines)
    _, labels, stats, _ = cv2.connectedComponentsWithStats(ink, 8)
    _, _, width, height, area = stats.T
    keep = (
        (height >= 4)
        & (height <= max(36, h * 0.035))
        & (width >= 2)
        & (width <= w * 0.09)
        & (area >= 7)
    )
    keep[0] = False
    return keep[labels].astype(np.uint8)


def visual_inventory(gray, words, identity_id, mask=None):
    """Always keep raster and interpretation separate. No inference of unreadable text or absence."""
    h, w = gray.shape
    if gray.min() == 255:
        yield Evidence(identity_id, "raster", "white_raster", "unknown", (0.0, 0.0, 1.0, 1.0))
        return
    if mask is None:
        mask = glyph_mask(gray)
    explained = np.zeros_like(mask)
    for word in words:
        if word["box"]:
            x, y, r, b = word["box"]
            explained[int(y * h) : int(b * h) + 1, int(x * w) : int(r * w) + 1] = 1
    # A bounding box clipping a few pixels must not veto an entire group.
    joined = cv2.dilate(mask, cv2.getStructuringElement(cv2.MORPH_RECT, (9, 3)))
    _, _, stats, _ = cv2.connectedComponentsWithStats(joined, 8)
    for x, y, width, height, _ in stats[1:].tolist():
        if width < 16 or height < 7 or height > max(55, h * 0.045):
            continue
        region = np.s_[y : y + height, x : x + width]
        total = int(mask[region].sum())
        if total < 24:
            continue
        missing = mask[region] & (1 - explained[region])
        if missing.sum() < max(20, total * 0.25):
            continue
        yy, xx = np.nonzero(missing)
        box = (
            (x + int(xx.min())) / w,
            (y + int(yy.min())) / h,
            (x + int(xx.max()) + 1) / w,
            (y + int(yy.max()) + 1) / h,
        )
        kind = "unrepresented_ink" if missing.sum() >= total * 0.9 else "partial_ink"
        yield Evidence(identity_id, "raster", kind, "unknown", box)
