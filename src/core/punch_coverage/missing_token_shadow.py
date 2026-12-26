"""Find text-like regions with no intersecting token in a frozen upright layout."""

from hashlib import sha256
import re

import numpy as np

from core.pipeline.fingerprints import fingerprint
from core.punch_coverage.inventory import ACCOUNTS, CLOCK, PUNCH, normalized_words
from core.punch_coverage.missing_token_geometry import segment
from core.punch_coverage.visual import DPI, MAX_PIXELS

POLICY = "missing-token-shadow.1"
MAX_WORDS = 8_000
LIMITATIONS = {"clipping", "degradation"}
ADMIN_LABEL = re.compile(r"(?:riepilog[oi])")


def _words(layout, identity):
    if (
        layout["page_no"] != identity.page_no
        or layout["width"] != identity.width
        or layout["height"] != identity.height
        or (layout.get("rotation_ccw") or 0) != identity.rotation_ccw
    ):
        raise ValueError("layout_frame_mismatch")
    if not isinstance(layout["words"], list) or len(layout["words"]) > MAX_WORDS:
        raise ValueError("invalid_layout_words_or_budget")
    if fingerprint(layout) != identity.layout_revision:
        raise ValueError("stale_layout_content")
    words, invalid = normalized_words(layout, identity)
    if invalid:
        raise ValueError("unverified_token_geometry")
    return words


def _visual_context(boxes, index, height):
    x0, _, x1, bottom = boxes[index]
    center = (x0 + x1) / 2
    dy = boxes[:, 3] - bottom
    dx = (boxes[:, 0] + boxes[:, 2]) / 2 - center
    row_peers = np.count_nonzero(
        (abs(dy) <= 0.34 * height) & (abs(dx) > 0) & (abs(dx) <= 16 * height)
    )
    column = (abs(dx) <= max(0.75 * height, 0.35 * (x1 - x0))) & (abs(dy) > height)
    column_dy = dy[column & (abs(dy) <= 14 * height)]
    above, below = -column_dy[column_dy < 0], column_dy[column_dy > 0]
    regular_pitch = bool(
        above.size and below.size and abs(above.min() - below.min()) <= 0.6 * height
    )
    return int(row_peers), int(column_dy.size), regular_pitch


def _heads(words):
    headings, explicit_clocks = [], []
    for word in words:
        text = word["text"]
        label = re.sub("[^a-z0-9]", "", text.lower())
        box = word["box"]
        if ACCOUNTS.fullmatch(label) or ADMIN_LABEL.fullmatch(label):
            headings.append(("accounting", box))
        elif PUNCH.fullmatch(label) or label in {"timbrature", "timbr", "movimenti"}:
            headings.append(("punch", box))
        if any(m["dir"] or m["compact"] for m in CLOCK.finditer(text)):
            explicit_clocks.append(box)
    return headings, explicit_clocks


def _scope(box, headings, explicit):
    x, y = (box[0] + box[2]) / 2, (box[1] + box[3]) / 2
    matches = [
        (b, role) for role, (l, _, r, b) in headings if b <= y and l - 0.008 <= x <= r + 0.008
    ]
    if matches and max(matches)[1] == "accounting":
        return "accounting_context"
    peers = sum(
        abs((l + r) / 2 - x) <= max(0.014, 0.5 * (r - l)) and 0.006 <= abs((t + b) / 2 - y) <= 0.2
        for l, t, r, b in explicit
    )
    if matches or peers >= 2:
        return "attendance_context"
    return "text_context"


def _candidate(run, box, index, boxes, words, headings, explicit, identity, raster_digest, shape):
    x0, y0, x1, y1 = box
    if np.any((words[:, 0] < x1) & (words[:, 2] > x0) & (words[:, 1] < y1) & (words[:, 3] > y0)):
        return None
    row_peers, column_peers, regular_pitch = _visual_context(boxes, index, run.height)
    score = 44 + 5 * min(run.glyphs, 7) + 4 * bool(row_peers) + 4 * bool(column_peers)
    score += 4 * regular_pitch - round(20 * run.baseline_spread)
    h, w = shape
    points = tuple(v * scale for v, scale in zip(box, (identity.width, identity.height) * 2))
    return dict(
        id=fingerprint([POLICY, identity.record()["id"], raster_digest, run.box]),
        kind="text_like_ink_without_token",
        bbox=box,
        bbox_upright_points=points,
        scope=_scope(box, headings, explicit),
        confidence=score,
        evidence=dict(
            glyphs=run.glyphs,
            ink_pixels=run.ink,
            raster_box=run.box,
            baseline_spread=round(run.baseline_spread, 3),
            row_peers=row_peers,
            column_peers=column_peers,
            regular_pitch=regular_pitch,
            paired_marks=run.paired_marks,
            ink_fraction=round(run.ink / ((x1 - x0) * w * (y1 - y0) * h), 3),
            intersecting_tokens=0,
        ),
    )


def analyze(identity, layout, gray, dpi, *, physical_limitation=None):
    """Report candidates or abstention, with no inference about values or completeness.

    The caller binds the raster to the PDF SHA and orientation. Layout content
    must match the pinned identity. A token of any confidence vetoes its region.
    """
    words = _words(layout, identity)
    if (
        gray.dtype != np.uint8
        or gray.ndim != 2
        or not 0 < gray.size <= MAX_PIXELS
        or type(dpi) is not int
        or not 72 <= dpi <= DPI
    ):
        raise ValueError("invalid_raster_or_budget")
    h, w = gray.shape
    if abs(w - identity.width * dpi / 72) > 3 or abs(h - identity.height * dpi / 72) > 3:
        raise ValueError("raster_frame_mismatch")
    if physical_limitation is not None and physical_limitation not in LIMITATIONS:
        raise ValueError("invalid_physical_limitation")
    digest = sha256(gray.tobytes()).hexdigest()
    runs, raster_status, limits = segment(gray, dpi)
    if physical_limitation is not None:
        limits.append(physical_limitation)

    boxes = np.asarray([r.box for r in runs]).reshape((-1, 4))
    normalized = boxes / (w, h, w, h)
    token_boxes = np.asarray([word["box"] for word in words]).reshape((-1, 4))
    headings, explicit = _heads(words)
    candidates = []
    # A possible cut at the page edge does not erase the visible interior.
    # The page remains on hold even when interior evidence can be localized.
    if physical_limitation is None:
        for i, (run, box) in enumerate(zip(runs, normalized.tolist())):
            candidate = _candidate(
                run,
                tuple(box),
                i,
                boxes,
                token_boxes,
                headings,
                explicit,
                identity,
                digest,
                gray.shape,
            )
            if candidate is not None:
                candidates.append(candidate)
    candidates.sort(key=lambda c: (-c["confidence"], c["bbox"][1], c["bbox"][0]))
    return dict(
        identity=identity.record(),
        policy=POLICY,
        raster_sha256=digest,
        dpi=dpi,
        raster_size=(w, h),
        raster_status=raster_status,
        token_count=len(words),
        glyph_runs=len(runs),
        candidate_count=len(candidates),
        candidates=candidates,
        limits=limits,
        status="HOLD_LIMITATION" if limits else "CANDIDATES" if candidates else "INDETERMINATE",
    )
