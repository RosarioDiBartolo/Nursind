"""Fixed exploratory positive coverage rules; no publication/automatic readiness."""

import calendar
from collections import Counter, defaultdict
from datetime import date, timedelta
import re
from statistics import median

from core.integration.revision_values import event_attributes
from core.semantic.models import event_pairing_status

EXPLICIT = re.compile(r"^([EU])\s*(\d{1,2})[:.]?(\d{2})$", re.I)
CLOCK = re.compile(r"^(\d{1,2})[:.](\d{2})$")
# Compact bare numbers can be employee IDs or codes. Never infer them as
# clocks without an explicit E/U prefix in this exploratory positive rule.
CLOCKLIKE_EXPLICIT = re.compile(r"^[EU]\s*\d", re.I)

_OCR_STAMP = re.compile(r"([EUeu£€0-9])\s*([0-2l][0-9])[:.]?([0-5][0-9])[*+sSpP]?")
_DAY = re.compile(r"(lu|ma|me|gi|ve|sa|do)\*?([0-3])\.?([0-9])", re.I)
_WEEK = ("lu", "ma", "me", "gi", "ve", "sa", "do")


def _dated_rows(ctx, rows, width):
    """Require a printed day. A broken date also needs two adjacent dated rows."""
    dates = {}
    period = ctx["period"]
    for line, item in ctx["row_dates"].items():
        if line not in rows or item.get("weekday_mismatch") is not False:
            continue
        day = date.fromisoformat(item["date"])
        if day.isoformat()[:7] != period or item.get("day", day.day) != day.day:
            continue
        if item.get("dow") and item["dow"].lower()[:2] != _WEEK[day.weekday()]:
            continue
        for w in rows[line][:3]:
            if w["x0"] > width * 0.12:
                break
            text = w["text"].strip()
            marker = _DAY.fullmatch(text)
            if text == f"{day.day:02}" or (
                marker and marker[1].lower() == _WEEK[day.weekday()]
                and marker[2] + marker[3] == f"{day.day:02}"
            ):
                dates[line] = day
                break
    order = sorted(rows, key=lambda k: rows[k][0]["y0"])
    for prev, line, nxt in zip(order, order[1:], order[2:]):
        if line in ctx["row_dates"] or prev not in dates or nxt not in dates:
            continue
        day = dates[prev] + timedelta(days=1)
        first = rows[line][0]
        marker = _DAY.fullmatch(first["text"].strip())
        if (dates[nxt] == day + timedelta(days=1) and first["x0"] <= width * 0.12
                and marker and marker[1].lower() == _WEEK[day.weekday()]
                and marker[2] + marker[3] == f"{day.day:02}"):
            dates[line] = day
    unique = Counter(dates.values())
    return {k: v.isoformat() for k, v in dates.items() if unique[v] == 1}


def _ocr_cells(ctx):
    layout = ctx["spatial_context"]
    width = layout["width"]
    rows = defaultdict(list)
    indices = set()
    for w in layout["words"]:
        i = w["word_index"]
        if not isinstance(i, int) or i < 0 or i in indices or not w.get("line_id"):
            raise ValueError("invalid_index")
        indices.add(i)
        rows[w["line_id"]].append(w)
    for row in rows.values():
        row.sort(key=lambda w: w["x0"])
    for line, day in _dated_rows(ctx, rows, width).items():
        row = rows[line]
        origin = row[0]
        for w in row:
            match = _OCR_STAMP.fullmatch(w["text"].strip())
            if not match or not (origin["x1"] <= w["x0"] < w["x1"] <= width):
                continue
            if max(origin["y0"], w["y0"]) >= min(origin["y1"], w["y1"]):
                continue
            direction = match[1].upper()
            if direction not in ("E", "U"):
                direction = None
            uncertain = "l" in match[2]
            if uncertain and not direction:
                continue
            clock = _clock(match[2].replace("l", "1"), match[3])
            if clock:
                yield (day, direction, clock), w, uncertain or not direction


def ocr_proposals(page, events):
    """Local additions only. Even text_match never establishes OCR page coverage.

    Review hypotheses (damaged digit or direction) never enter changes.
    """
    def result(reason, status="hold", changes=None, review=None):
        return dict(status=status, reason=reason, changes=changes or [], review=review or [])

    try:
        ctx = page["integration_context"]
        cells = list(_ocr_cells(ctx))
        width = ctx["spatial_context"]["width"]
        revision = page["geometry"]["layout_revision"]
        actual = Counter()
        occupied = set()
        for event in events:
            a = event_attributes(event)
            anchor = event["anchor"]
            if not a["date"] or a["direction"] not in ("E", "U") or not a["time"]:
                return result("ambiguous_event")
            actual[a["date"], a["direction"], a["time"]] += 1
            if anchor.get("word_indices"):
                if not revision or anchor.get("layout_revision") != revision:
                    return result("stale_anchor")
                occupied.update(anchor["word_indices"])
    except (AttributeError, KeyError, TypeError, ValueError, OverflowError):
        return result("invalid_ocr_context")
    if not cells or not actual:
        return result("no_supported_cells")
    printed = Counter(s for s, _, uncertain in cells if not uncertain)
    # Establish direction and column from two other dates, never by alternation.
    supported = [(s, w["x0"]) for s, w, uncertain in cells
                 if not uncertain and printed[s] == actual[s] == 1]
    unmatched_days = {s[0] for s in actual - printed}
    candidates = []
    for stamp, w, uncertain in cells:
        day, direction, time = stamp
        if (stamp in actual or day in unmatched_days
                or w["word_index"] in occupied or time in {"00:00", "24:00"}):
            continue
        lane = [(s[0], s[1]) for s, x in supported
                if s[0] != day and abs(w["x0"] - x) <= 0.012 * width]
        directions = {v for _, v in lane}
        if len({d for d, _ in lane}) < (2 if direction else 3) or len(directions) != 1:
            continue
        if direction and direction not in directions:
            continue
        # A first punch can be an exit. A consistent column is useful for
        # locating a damaged prefix, never for reconstructing that direction.
        if (not direction and any((day, s, time) in actual for s in ("E", "U"))
                and not any(s[0] == day and s[2] == time and abs(w["x0"] - x) > 0.012 * width
                            for s, x in supported)):
            continue
        candidates.append((stamp, w, uncertain))
    multiplicity = Counter(s for s, _, _ in candidates)
    changes, review = [], []
    for stamp, w, uncertain in candidates:
        if multiplicity[stamp] != 1 or printed[stamp] > 1:
            continue
        if uncertain:
            day, sign, clock = stamp
            review.append(dict(action="inspect", date=day, direction=sign,
                               time=clock if not sign else "?" + clock[1:],
                               issue="digit" if sign else "direction", words=[w["word_index"]]))
        else:
            changes.append(dict(action="add", target=None, before=None, after=stamp,
                                words=[w["word_index"]]))
    if changes:
        return result("partial_explicit_ocr", "proposal", changes, review)
    if review:
        return result("ambiguous_token", review=review)
    if printed == actual and len(cells) == sum(actual.values()):
        return result("explicit_tokens_only", "text_match")
    return result("unsupported_cells")


def _clock(hour, minute):
    h, m = int(hour), int(minute)
    if not (0 <= h <= 23 and 0 <= m <= 59 or h == 24 and m == 0):
        return None
    return f"{h:02}:{m:02}"


def _word(text):
    text = str(text).strip()
    match = EXPLICIT.fullmatch(text)
    if match:
        return match[1].upper(), _clock(match[2], match[3])
    match = CLOCK.fullmatch(text)
    if match:
        return None, _clock(match[1], match[2])
    return None, None


def metadata_rules(row, page):
    """Fixed thresholds designed before scoring; all failures abstain."""
    out = {"legacy_functional_ready": row.get("state") == "READY"}
    entities = [e for e in page["entities"] if e["type"] == "event"]
    ready = [e for e in entities if event_pairing_status(e) == "READY"]
    unresolved = any(event_pairing_status(e) not in ("READY", "EXCLUDED") for e in entities)
    counts = row.get("delivery_counts") or {}
    clean = (
        row.get("state") in ("READY", "REVIEW_REQUIRED")
        and row.get("delivery_gap") is False
        and not any(counts.values())
        and not unresolved
    )
    out["profile_no_operational_gap"] = clean
    ctx = page.get("integration_context") or {}
    layout = ctx.get("spatial_context") or {}
    period = ctx.get("period")
    dates = ctx.get("row_dates") or {}
    try:
        year, month = map(int, period.split("-"))
        expected = {
            f"{year:04}-{month:02}-{day:02}"
            for day in range(1, calendar.monthrange(year, month)[1] + 1)
        }
        actual = {d.get("date") for d in dates.values()}
        full = bool(
            dates
            and actual == expected
            and all(d.get("weekday_mismatch") is False for d in dates.values())
        )
    except (AttributeError, TypeError, ValueError):
        full = False
    out["profile_full_month_rows"] = clean and full
    event_keys = Counter()
    for e in ready:
        a = event_attributes(e)
        event_keys[(a["date"], a["time"], a["direction"])] += 1
    words = layout.get("words") or []
    words_by_index = {w.get("word_index"): w for w in words}
    clock_tokens = Counter()
    ambiguous = 0
    for w in words:
        if w.get("line_id") not in dates:
            continue
        text = str(w.get("text", "")).strip()
        direction, clock = _word(text)
        if direction and clock:
            clock_tokens[(dates[w["line_id"]]["date"], clock, direction)] += 1
        elif CLOCKLIKE_EXPLICIT.match(text):
            ambiguous += 1
    explicit = (
        bool(clock_tokens)
        and not ambiguous
        and clock_tokens == event_keys
        and all(v == 1 for v in clock_tokens.values())
    )
    out["profile_full_rows_explicit_clock_bijection"] = clean and full and explicit
    # Learn *positions only*, not truth, from established event-anchor lanes:
    # fixed .025 page-width clustering and at least 2 distinct supported days.
    W = layout.get("width")
    support = []
    if isinstance(W, (int, float)) and W > 0:
        for e in ready:
            a = event_attributes(e)
            for idx in e.get("anchor", {}).get("word_indices", []):
                w = words_by_index.get(idx)
                if not w or w.get("line_id") not in dates:
                    continue
                _, clock = _word(w.get("text"))
                if clock != a["time"] or dates[w["line_id"]]["date"] != a["date"]:
                    continue
                try:
                    support.append(
                        (
                            (w["x0"] + w["x1"]) / (2 * W),
                            a["direction"],
                            a["date"],
                            (w["x1"] - w["x0"]) / W,
                        )
                    )
                except (KeyError, TypeError):
                    continue
    lanes = []
    for x, d, day, width in sorted(support):
        if not lanes or abs(x - median([v[0] for v in lanes[-1]])) > 0.025:
            lanes.append([])
        lanes[-1].append((x, d, day, width))
    valid_lanes = []
    for points in lanes:
        dirs = {v[1] for v in points}
        days = {v[2] for v in points}
        if len(dirs) == 1 and len(days) >= 2:
            valid_lanes.append(
                (
                    median([v[0] for v in points]),
                    next(iter(dirs)),
                    max(0.012, median([v[3] for v in points]) / 2),
                )
            )
    lane_tokens = Counter()
    lane_uncertain = 0
    if valid_lanes:
        for w in words:
            if w.get("line_id") not in dates:
                continue
            try:
                x = (w["x0"] + w["x1"]) / (2 * W)
            except (KeyError, TypeError):
                continue
            found = [v for v in valid_lanes if abs(x - v[0]) <= v[2]]
            if not found:
                continue
            direction, clock = _word(w.get("text"))
            if len(found) != 1 or not clock or (direction and direction != found[0][1]):
                lane_uncertain += 1
                continue
            lane_tokens[(dates[w["line_id"]]["date"], clock, found[0][1])] += 1
    lane_ok = (
        bool(lane_tokens)
        and not lane_uncertain
        and lane_tokens == event_keys
        and all(v == 1 for v in lane_tokens.values())
    )
    out["profile_full_rows_supported_lane_clock_bijection"] = clean and full and lane_ok
    # Pure graphical anchor availability is not a page-state blocker; the
    # lane rule may abstain if it lacks evidence. Source-only semantic gold
    # attestation is an independent page-specific proof path.
    return out


def m5_rules(shadow):
    metrics = (shadow.get("metrics") or {}).get("effective") or {}
    ready = metrics.get("functional_state") == "READY"
    no_suspect = shadow.get("coverage_status") != "SUSPECT"
    rows = (
        metrics.get("recognized_rows", 0) > 0
        and metrics.get("row_issue") is None
        and metrics.get("day_support_ratio") == 1
    )
    anchors = (
        metrics.get("observed_anchor_ratio") == 1 and metrics.get("evaluated_occurrences", 0) > 0
    )
    # "unknown_role" is unresolved token role, not positive coverage.
    reasons = metrics.get("reasons") or {}
    no_contradiction = not any(
        reasons.get(x)
        for x in (
            "unrepresented_occurrence",
            "event_without_layout_support",
            "identity_or_anchor_conflict",
        )
    )
    return dict(
        m5_legacy_ready=ready,
        m5_ready_non_suspect=ready and no_suspect,
        m5_ready_rows_supported=ready and no_suspect and rows,
        m5_ready_rows_clocks_anchors=ready and no_suspect and rows and anchors and no_contradiction,
        m5_ready_strict_no_uncertain=ready
        and no_suspect
        and rows
        and anchors
        and no_contradiction
        and metrics.get("uncertain") == 0,
        m5_actual_supported=shadow.get("coverage_status") == "SUPPORTED"
        and shadow.get("scope") == "exhaustive",
    )
