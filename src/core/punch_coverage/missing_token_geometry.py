"""Image-only glyph segmentation for the missing-token shadow diagnostic."""

from dataclasses import dataclass
from bisect import bisect_left, bisect_right
from itertools import pairwise
from statistics import median

import cv2
import numpy as np

MAX_COMPONENTS = 12_000


@dataclass(frozen=True)
class GlyphRun:
    box: tuple[int, int, int, int]
    glyphs: int
    ink: int
    baseline_spread: float
    height: float
    paired_marks: bool


def _without_rules(gray, dpi):
    ink = cv2.adaptiveThreshold(
        cv2.GaussianBlur(gray, (3, 3), 0),
        1,
        cv2.ADAPTIVE_THRESH_GAUSSIAN_C,
        cv2.THRESH_BINARY_INV,
        max(3, round(dpi * 0.17) | 1),
        9,
    )
    length = max(15, round(dpi * 0.28))
    for shape in ((1, length), (length, 1)):
        rules = cv2.morphologyEx(ink, cv2.MORPH_OPEN, np.ones(shape, np.uint8))
        ink[rules != 0] = 0
    return ink


def _baseline_groups(glyphs):
    rows = []
    active = []
    for glyph in sorted(glyphs, key=lambda g: (g[3], g[0])):
        bottom, height = glyph[3], glyph[3] - glyph[1]
        active = [row for row in active if bottom - row[0][3] <= (row[0][3] - row[0][1]) * 0.32]
        compatible = [row for row in active if 0.62 <= height / (row[0][3] - row[0][1]) <= 1.6]
        if compatible:
            min(compatible, key=lambda row: bottom - row[0][3]).append(glyph)
        else:
            row = [glyph]
            rows.append(row)
            active.append(row)
    return rows


def _paired_marks(a, b, small, starts):
    """Two compact, vertically stacked marks can bridge a large glyph gap."""
    top, bottom = min(a[1], b[1]), min(a[3], b[3])
    height = bottom - top
    left = bisect_left(starts, a[2])
    right = bisect_right(starts, b[0])
    dots = [
        (x + w / 2, y + h / 2)
        for x, y, w, h in small[left:right]
        if x + w <= b[0]
        and 0.12 * height <= max(w, h) <= 0.46 * height
        and top + 0.12 * height <= y + h / 2 <= bottom - 0.07 * height
    ]
    return any(
        abs(x - other_x) <= 0.22 * height and 0.26 * height <= abs(y - other_y) <= 0.65 * height
        for i, (x, y) in enumerate(dots)
        for other_x, other_y in dots[i + 1 :]
    )


def _runs(row, small, starts):
    ordered = sorted(row)
    breaks = {0, len(ordered)}
    possible_bridges = []
    for i, (a, b) in enumerate(pairwise(ordered), start=1):
        scale = min(a[3] - a[1], b[3] - b[1])
        gap = b[0] - a[2]
        if gap > max(2, round(0.58 * scale)):
            breaks.add(i)
        if 0.28 * scale <= gap <= 1.65 * scale and _paired_marks(a, b, small, starts):
            possible_bridges.append(i)
    refined = set()
    for i in possible_bridges:
        # This compact proposal supplements general whitespace segmentation.
        # It is based on shape and spacing alone and carries no recognized value.
        if i + 2 > len(ordered) or i + 1 in breaks:
            continue
        left = max(i - 3, max(j for j in breaks if j < i))
        right = i + 2
        if refined and left < max(end for _, end in refined):
            continue
        breaks.discard(i)
        breaks.update((left, right))
        refined.add((left, right))
    for left, right in pairwise(sorted(breaks)):
        yield ordered[left:right], (left, right) in refined


def segment(gray, dpi):
    """Return tight text-like runs, safe raster observations and physical limits."""
    h, w = gray.shape
    low, high, _, _ = cv2.minMaxLoc(gray)
    if low >= 225 and high - low <= 2:
        return [], "blank_raster", []
    if high - low < 35 or high < 120:
        return [], "low_contrast", ["degraded_raster"]
    ink = _without_rules(gray, dpi)
    count, _, stats, _ = cv2.connectedComponentsWithStats(ink, connectivity=8)
    if cv2.countNonZero(ink) > 0.27 * h * w:
        return [], "dense_residual", ["degraded_raster"]
    if count > MAX_COMPONENTS:
        return [], "component_budget", ["component_budget_exceeded"]

    glyphs = []
    small = []
    min_height = max(4, round(dpi * 0.022))
    max_height = max(min_height, round(dpi * 0.25))
    for x, y, cw, ch, area in stats[1:].tolist():
        if 2 <= cw <= max_height // 3 and 2 <= ch <= max_height // 3 and area >= 4:
            small.append((x, y, cw, ch))
        if (
            min_height <= ch <= max_height
            and max(2, 0.12 * ch) <= cw <= 1.65 * ch
            and max(6, 0.13 * cw * ch) <= area
        ):
            glyphs.append((x, y, x + cw, y + ch, area))
    small.sort()
    starts = [x for x, _, _, _ in small]

    runs = []
    clipped = False
    for row in _baseline_groups(glyphs):
        for group, paired_marks in _runs(row, small, starts):
            if len(group) < 3:
                continue
            left, top, right, bottom, area = zip(*group)
            height = median(b - t for t, b in zip(top, bottom))
            box = (min(left), min(top), max(right), max(bottom))
            if box[2] - box[0] < 1.1 * height:
                continue
            if box[0] <= 1 or box[1] <= 1 or box[2] >= w - 1 or box[3] >= h - 1:
                clipped = True
                continue
            runs.append(
                GlyphRun(
                    box,
                    len(group),
                    sum(area),
                    (max(bottom) - min(bottom)) / height,
                    height,
                    paired_marks,
                )
            )
    limits = ["text_like_ink_at_page_edge"] if clipped else []
    return runs, "glyph_runs" if runs else "no_glyph_runs", limits
