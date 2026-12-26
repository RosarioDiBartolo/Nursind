"""Measure page structure before asking whether the parser found any rows."""

import re

import numpy as np

from core.punch_coverage.contract import PageStructure, Obligation
from core.punch_coverage.inventory import PUNCH


def _band_counts(mask):
    """Count separated horizontal glyph bands and repeated aligned groups."""
    if mask is None:
        return 0, 0
    h, w = mask.shape
    active = mask.sum(axis=1) >= max(5, w // 200)
    edges = np.flatnonzero(np.diff(np.r_[False, active, False]))
    groups = []
    for top, bottom in edges.reshape(-1, 2):
        if not 4 <= bottom - top <= max(36, 0.05 * h):
            continue
        x = np.flatnonzero(mask[top:bottom].any(axis=0))
        if len(x) < 8:
            continue
        starts = x[np.r_[True, np.diff(x) > max(8, w // 80)]]
        groups.append({int(col * 32 / w) for col in starts})
    if not groups:
        return 0, 0
    recurrent = {x for x in range(32) if sum(x in group for group in groups) >= 3}
    return len(groups), sum(len(group & recurrent) >= 2 for group in groups)


def _outside(words, identity):
    outside = boundary = 0
    for w in words:
        if w["box"] is not None:
            continue
        coords = [w.get(k) for k in ("x0", "y0", "x1", "y1")]
        if not all(isinstance(v, (float, int)) for v in coords):
            continue
        x, y, r, b = coords
        if x < r and y < b:
            if x >= identity.width or r <= 0 or y >= identity.height or b <= 0:
                outside += 1
            elif min(x, y) < 0 or r > identity.width or b > identity.height:
                boundary += 1
    return outside, boundary


def structure(identity, words, observations, anchors, gray, mask, blank_verified):
    bands, repeated = _band_counts(mask)
    labels = [re.sub("[^a-z0-9]", "", w["text"].lower()) for w in words if w["box"]]
    headers = sum(
        bool(PUNCH.fullmatch(t)) or t in ("timbrature", "timbr", "movimenti") for t in labels
    )
    absences = sum(
        t in {"assenza", "assenze", "assente", "ferie", "riposo", "malattia", "congedo"}
        for t in labels
    )
    payroll = {
        t
        for t in labels
        if t
        in {
            "cedolino",
            "competenze",
            "ritenute",
            "ritenuta",
            "imponibile",
            "lordo",
            "netto",
            "retribuzione",
            "trattenute",
            "contributi",
            "stipendio",
        }
    }
    # Only use a positive family of printed payroll labels, never an absence of rows alone.
    clocks = sum(
        e.kind == "clock" and e.role == "punch" and e.direction is not None and e.bbox is not None
        for e in observations
    )
    sideways = [
        (w["box"][3] - w["box"][1]) * identity.height
        > 1.2 * (w["box"][2] - w["box"][0]) * identity.width
        for w in words
        if w["box"] and len(w["text"].strip()) >= 4
    ]
    sideways_ratio = sum(sideways) / len(sideways) if len(sideways) >= 20 else None
    raster = "unavailable" if gray is None else "white" if gray.min() == 255 else "ink"
    if raster == "white" and not words and blank_verified:
        signal = "documented_blank"
    elif raster == "white":
        signal = "unverified_blank"
    elif (anchors >= 3 and (headers or clocks)) or (clocks >= 2 and (headers or repeated >= 3)):
        signal = "timecard_like"
    elif "cedolino" in payroll and len(payroll) >= 4 and not clocks and anchors < 3:
        signal = "payroll_like"
    elif absences and not clocks:
        signal = "absence_hint"
    elif repeated >= 3 or anchors >= 3:
        signal = "tabular_uncertain"
    else:
        signal = "indeterminate"
    outside, boundary = _outside(words, identity)
    return PageStructure(
        identity.record()["id"],
        signal,
        raster,
        bands,
        repeated,
        anchors,
        clocks,
        absences,
        headers,
        len(payroll),
        sideways_ratio,
        outside,
        boundary,
    ).record()


def row_check(observed, page, stage):
    # Only this comparison reads the downstream representation.
    rows = sum(e["type"] == "daily_row" and not e.get("excluded") for e in page["entities"])
    if rows:
        return rows, None
    signal = observed["signal"]
    if signal == "documented_blank":
        return rows, None
    suspected = signal == "timecard_like"
    issue = Obligation(
        observed["identity_id"],
        stage,
        "timecard_without_rows" if suspected else "no_rows_" + signal,
        (observed["id"],),
        "check_row_structure" if suspected else "inspect_page",
        "OPEN" if suspected else "INDETERMINATE",
    )
    return rows, issue.record()
