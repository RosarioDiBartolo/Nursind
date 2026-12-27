"""Fixed exploratory positive coverage rules; no publication/automatic readiness."""

import calendar
from collections import Counter
import re
from statistics import median

from core.integration.revision_values import event_attributes
from core.semantic.models import event_pairing_status

EXPLICIT = re.compile(r"^([EU])\s*(\d{1,2})[:.]?(\d{2})$", re.I)
CLOCK = re.compile(r"^(\d{1,2})[:.](\d{2})$")
# Compact bare numbers can be employee IDs or codes. Never infer them as
# clocks without an explicit E/U prefix in this exploratory positive rule.
CLOCKLIKE_EXPLICIT = re.compile(r"^[EU]\s*\d", re.I)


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
