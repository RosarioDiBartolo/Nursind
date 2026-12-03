"""Incremental layout prototypes. Similarity only informs the order of attempts."""

import math
import re


def fingerprint(layout, text):
    layout = layout or {}
    words = layout.get("words", ())
    width = max(1, layout.get("width", 1))
    height = max(1, layout.get("height", 1))
    columns, clocks, bands = [0] * 8, [0] * 8, [0] * 8
    for word in words:
        x = max(0, min(7, int(8 * word["x0"] / width)))
        y = max(0, min(7, int(8 * word["y0"] / height)))
        columns[x] += 1
        bands[y] += 1
        if re.search(r"\d[:.]\d{2}", word["text"]):
            clocks[x] += 1
    header = " ".join(text.lower().splitlines()[:16])
    features = [
        min(2, width / height) / 2,
        min(1, len(words) / 600),
        min(1, len(layout.get("lines", ())) / 75),
    ]
    for bins in (columns, clocks, bands):
        total = max(1, sum(bins))
        features.extend(value / total for value in bins)
    features.extend(
        float(token in header)
        for token in ("transiti", "timbrature", "presenz", "verso", "usc", "mensile")
    )
    lines = text.splitlines()
    dated = sum(bool(re.match(r"^\s*\d{1,2}/\d{1,2}/\d{2,4}\b", line)) for line in lines)
    features.append(dated / max(1, len(lines)))
    return features


def nearest(vector, prototypes):
    candidates = [(math.dist(vector, other), index) for index, other in prototypes if len(other) == len(vector)]
    distance, index = min(candidates, default=(float("inf"), None))
    return index if distance < 0.34 else None
