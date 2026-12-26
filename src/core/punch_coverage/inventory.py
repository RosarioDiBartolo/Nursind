"""Independent layout inventory. Never use parser rows, classifications or event values."""

from collections import defaultdict
from datetime import date
import re

from core.punch_coverage.contract import Evidence, check_box

CLOCK = re.compile(
    r"(?<![\dA-Za-z])(?P<dir>[eu])?\s*(?P<h>\d{1,2})[:.,](?P<m>\d{2})(?!\d)(?P<mark>[rm])?(?![a-z])"
    r"|(?<![\dA-Za-z])(?P<compact>[eu])(?P<hh>\d{2})(?P<mm>\d{2})(?!\d)",
    re.I,
)
DATE = re.compile(r"(?<!\d)(\d{1,2})[./-](\d{1,2})[./-](\d{4}|\d{2})(?!\d)")
PUNCH = re.compile(r"(ent(?:rata)?|usc(?:ita)?|in|out)\d*$")
ACCOUNTS = re.compile(
    r"(?:tot(?:al[ei])?|saldo|debit[oi]|durata|teoric[oa]|straordinar(?:io|ie)|mensa|pausa|causale|residuo|dovut[oe]|credito)\d*$"
)
WEEKDAY = re.compile(r"(lu|ma|me|gi|ve|sa|do)(?:n|r|o|b|m)?\*?", re.I)


def normalized_words(layout, identity):
    output = []
    seen = set()
    invalid = 0
    for w in layout.get("words") or ():
        idx = w["word_index"]
        if not isinstance(idx, int) or idx < 0 or idx in seen:
            raise ValueError("ambiguous_word_identity")
        seen.add(idx)
        try:
            box = check_box(
                (
                    w["x0"] / identity.width,
                    w["y0"] / identity.height,
                    w["x1"] / identity.width,
                    w["y1"] / identity.height,
                )
            )
        except (ValueError, TypeError, KeyError):
            invalid += 1
            box = None
        output.append(dict(w, box=box))
    return output, invalid


def _label(text):
    return re.sub("[^a-z0-9]", "", text.lower())


def _headers(words):
    labels = []
    for w in words:
        label = _label(w["text"])
        if not w["box"]:
            continue
        direction = None
        if PUNCH.fullmatch(label):
            direction = "E" if label.startswith(("ent", "in")) else "U"
        elif not ACCOUNTS.fullmatch(label):
            continue
        x, y, r, b = w["box"]
        labels.append(((x + r) / 2, b, max(0.019, (r - x) * 0.75), direction))
    return labels


def punch_bands(words):
    """Weak, page-local priors from headers and repeated explicit clock prefixes."""
    bands = []
    explicit = []
    for w in words:
        if not w["box"]:
            continue
        x, y, r, b = w["box"]
        label = _label(w["text"])
        if PUNCH.fullmatch(label):
            bands.append((max(0, x - 0.006), b, min(1, r + 0.006), 1.0))
        elif label in ("timbr", "timbrature", "movimenti"):
            # Group header. Stop at the next distinct heading, cap the extrapolation.
            ends = [
                other["box"][0]
                for other in words
                if other["box"]
                and other["box"][0] > r
                and abs(other["box"][1] - y) < 0.012
                and len(_label(other["text"])) >= 3
            ]
            bands.append((x, b, min([1.0, x + 0.25, *ends]), 1.0))
        if any(m["dir"] or m["compact"] for m in CLOCK.finditer(w["text"])):
            explicit.append(w["box"])
    if len(explicit) >= 2:
        for x, y, r, b in explicit:
            pad = max(0.015, r - x)
            bands.append((max(0, x - pad), 0.0, min(1, r + pad), 1.0))
    return bands


def in_band(box, bands):
    if not box:
        return False
    cx, cy = (box[0] + box[2]) / 2, (box[1] + box[3]) / 2
    return any(x <= cx <= r and y <= cy <= b for x, y, r, b in bands)


def _role(box, headers, explicit, marker, previous):
    if explicit:
        return "punch", explicit.upper()
    if previous and previous.get("box") and box and 0 <= box[0] - previous["box"][2] < 0.022:
        label = _label(previous["text"])
        if label in ("e", "u"):
            return "punch", label.upper()
        if ACCOUNTS.fullmatch(label):
            return "accounting", None
    if box:
        center = (box[0] + box[2]) / 2
        nearby = [
            (abs(center - x), -y, dir_)
            for x, y, radius, dir_ in headers
            if y <= box[1] and abs(center - x) <= radius
        ]
        if nearby:
            closest = min(nearby, key=lambda a: a[:2])
            if any(k[2] != closest[2] and abs(k[0] - closest[0]) < 0.002 for k in nearby):
                return "unknown", None
            if closest[2]:
                return "punch", closest[2]
            if not marker:
                return "accounting", None
    return ("marker" if marker else "unknown"), None


def _date_hint(line):
    """Use only printed row evidence. Never carry a date across a continuation."""
    head = [w["text"].strip() for w in line[:3] if w.get("box") and w["box"][0] < 0.27]
    for t in head:
        full = DATE.fullmatch(t)
        if full and len(full[3]) == 4:
            try:
                d = date(int(full[3]), int(full[2]), int(full[1]))
                return d.day, d.isoformat()
            except ValueError:
                return None, None
    if len(head) > 1 and WEEKDAY.fullmatch(head[1]) and head[0].isdecimal() and len(head[0]) <= 2:
        day = int(head[0])
        if 1 <= day <= 31:
            return day, None
    return None, None


def _occurrences(word):
    text = word["text"]
    dates = [m.span() for m in DATE.finditer(text)]
    for match in CLOCK.finditer(text):
        start, end = match.span()
        if any(start < b and end > a for a, b in dates):
            continue
        h, m = int(match["h"] or match["hh"]), int(match["m"] or match["mm"])
        valid = h < 24 and m < 60 or h == 24 and m == 0
        box = word["box"]
        if box and (start or end < len(text)):
            x, y, r, b = box
            step = (r - x) / len(text)
            box = (x + step * start, y, min(r, x + step * end), b)
        yield match, box, f"{h:02}:{m:02}" if valid else None


def inventory(words, identity_id, bands=()):
    lines = defaultdict(list)
    for w in words:
        lines[w.get("line_id") or ("single", w["word_index"])].append(w)
    headers = _headers(words)
    for line in lines.values():
        line.sort(key=lambda w: (w.get("box") or (2,))[0])
        day, full_date = _date_hint(line)
        previous = None
        for w in line:
            score = w.get("confidence")
            if not isinstance(score, (int, float)) or not 0 <= score <= 100:
                score = None
            origin = "ocr" if score is not None else "layout"
            base = dict(
                identity_id=identity_id,
                origin=origin,
                word_indices=(w["word_index"],),
                day=day,
                date=full_date,
                confidence=score,
            )
            found = False
            for match, box, clock in _occurrences(w):
                explicit = match["dir"] or match["compact"]
                role, direction = _role(box, headers, explicit, match["mark"], previous)
                # A projected subspan inside a fused token is not a second column anchor.
                if found and not explicit and role == "punch":
                    role, direction = ("marker" if match["mark"] else "unknown"), None
                found = True
                kind = "clock" if clock else "malformed_clock"
                yield Evidence(
                    **base,
                    kind=kind,
                    role=role,
                    bbox=box,
                    direction=direction,
                    span=match.span(),
                    clock=clock,
                )
            if not found and (
                score is not None
                and score < 65
                or in_band(w["box"], bands)
                and len(w["text"].strip()) >= 3
            ):
                role, _ = _role(w["box"], headers, None, None, None)
                kind = (
                    "uncertain_text" if score is not None and score < 65 else "unclassified_in_band"
                )
                if role == "unknown" and in_band(w["box"], bands):
                    role = "punch_zone"
                yield Evidence(**base, kind=kind, role=role, bbox=w["box"])
            previous = w
