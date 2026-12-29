"""Lossless quarter turns of a saved word layout, relative to its current frame."""

import copy
from types import SimpleNamespace
from core.pdf import group_words_into_lines


def quarter_turn(layout, identity, delta):
    if delta not in (90, 270):
        raise ValueError("invalid quarter turn")
    changed = copy.deepcopy(layout)
    w, h = identity.width, identity.height
    changed.update(width=h, height=w, rotation_ccw=(identity.rotation_ccw + delta) % 360)
    for word in changed["words"]:
        x, y, r, b = (word[k] for k in ("x0", "y0", "x1", "y1"))
        coords = (y, w - r, b, w - x) if delta == 90 else (h - b, x, h - y, r)
        word.update(dict(zip(("x0", "y0", "x1", "y1"), coords)))
    changed["lines"] = group_words_into_lines(
        changed["words"], page_index=identity.page_no, y_tolerance=3
    )
    return changed


def valid_frame(layout):
    width, height = layout.get("width"), layout.get("height")
    words = layout.get("words") or []
    if not (
        all(isinstance(n, (float, int)) and 0 < n < float("inf") for n in (width, height))
        and (layout.get("rotation_ccw") or 0) in (0, 90, 180, 270)
        and isinstance(layout.get("page_no"), int)
        and words
    ):
        return False
    ids = set()
    for word in words:
        if not isinstance(word, dict):
            return False
        index = word.get("word_index")
        if not isinstance(index, int) or index in ids or not isinstance(word.get("text"), str):
            return False
        ids.add(index)
        if not all(isinstance(word.get(k), (float, int)) for k in ("x0", "x1", "y0", "y1")):
            return False
        if not (0 <= word["x0"] < word["x1"] <= width and 0 <= word["y0"] < word["y1"] <= height):
            return False
    bound = {}
    for line in layout.get("lines") or []:
        if not isinstance(line, dict) or not line.get("line_id"):
            return False
        for index in line.get("word_indices") or []:
            if not isinstance(index, int) or index in bound:
                return False
            bound[index] = line["line_id"]
    return bound.keys() == ids and all(bound[w["word_index"]] == w.get("line_id") for w in words)


def turn(layout, delta):
    if not delta:
        return layout
    if delta == 180:
        layout = turn(layout, 90)
        delta = 90
    frame = SimpleNamespace(
        width=layout["width"],
        height=layout["height"],
        page_no=layout["page_no"],
        rotation_ccw=layout.get("rotation_ccw") or 0,
    )
    return quarter_turn(layout, frame, delta)
