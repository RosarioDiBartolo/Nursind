"""Advisory coverage only. No state transition or delivery filter."""
from collections import Counter, defaultdict
from datetime import date
import hashlib
import json
import re


def digest(obj):
    raw = json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode()).hexdigest()


def negative_valid(region, key, frame, source, policy, month):
    receipt = region.get("receipt") or {}
    task = receipt.get("task", {})
    ink = receipt.get("ink", {})
    return (
        receipt.get("checksum") == digest({k: v for k, v in receipt.items() if k != "checksum"})
        and key in receipt.values() and receipt.get("frame") == frame
        and receipt.get("source") == source and receipt.get("policy") == policy
        and receipt.get("status") == region["status"] == "no_glyph_unverified"
        and ink.get("glyph_like_ink") is False and bool(ink.get("raster_sha256"))
        and all(task.get(k) == region[k] for k in ("date", "roi", "bbox"))
        and bool(month) and region["date"].startswith(month + "-")
    )


def verify_regions(record, key, frame, month):
    source, policy, status, checksum, payload = record
    if status != "complete" or digest(payload) != checksum or payload["frame"] != frame:
        return "checkpoint", 0
    regions = payload["regions"]
    if not regions or len({v["search"] for v in regions}) != len(regions):
        return "search_identity", 0
    seen = set()
    for region in regions:
        if region["status"] == "anchored":
            continue
        if not negative_valid(region, key, frame, source, policy, month):
            return "region_unresolved", len(seen)
        if region["roi"] in seen:
            return "duplicate_roi", len(seen)
        seen.add(region["roi"])
    return "", len(seen)


def reconcile_rows(searches, checkpoint, page, effective):
    """Match every occurrence by ID, dated row, token, direction, time and geometry."""
    if digest(searches) != checkpoint["search_sha"]:
        return "search_changed"
    rows = [s for s in searches if s["kind"] == "observed_daily_row"]
    lanes = {s["search_id"]: s for s in searches if s["kind"] == "expected_punch_lane"}
    regions = {s["search"]: s["status"] for s in checkpoint["regions"]}
    if lanes.keys() != regions.keys() or not rows:
        return "lanes"
    daily = Counter(i for r in rows for i in r["event_ids"])
    if daily != Counter(effective.keys()):
        return "row_multiplicity"
    for sid, lane in lanes.items():
        ids = lane["event_ids"]
        if bool(ids) != (regions[sid] == "anchored") or lane["gap_ids"]:
            return "lane_gap"
        if any(i not in effective or effective[i][0][:10] != lane["expected_date"] for i in ids):
            return "lane_identity"
    entities = {e["id"]: e for e in page["entities"] if e["type"] == "event"}
    diag = page["diagnostics"]
    tokens = diag.get("punches", [])
    if diag.get("uncertain") or diag.get("signals", {}).get("unclassified_clock_signals"):
        return "unresolved_clock"
    if any(t.get("status") != "matched" for t in tokens):
        return "unresolved_token"
    by_id = {t["event_id"]: t for t in tokens}
    if len(tokens) != len(by_id) or len(tokens) != len(effective):
        return "token_multiplicity"
    used = set()
    for row in rows:
        if row["gap_ids"]:
            return "row_gap"
        for eid in row["event_ids"]:
            entity = entities.get(eid, {})
            value = entity.get("value", {})
            token = by_id.get(value.get("event_id"))
            if not token or not (entity.get("anchor") or {}).get("boxes"):
                return "anchor"
            ts, direction = effective[eid]
            if (value.get("event_ts"), value.get("event_kind")) != (ts, direction):
                return "entity_value"
            if (row["expected_date"], row["line_id"], ts[11:16], direction) != (
                ts[:10], token["line_id"], token["time"], token.get("resolved_direction") or token.get("direction")
            ):
                return "token_value"
            pos = (token["line_id"], token.get("page_word_index"), token.get("char_start"))
            if pos in used or pos[1] is None:
                return "token_identity"
            used.add(pos)
    return ""


def pairing_issues(history):
    """Count unmatched or zero-duration representatives, or return None for invalid input."""
    import pandas as pd
    from core.events.filtering.service import _clean_events_df
    from core.shift_logic import PairsCloser
    from core.shifts.pairing.event_normalization import (
        dedupe_events, events_to_partial_pairs, normalize_events_file,
    )
    from core.shifts.pairing.options import DEFAULT_MAX_GAP_HOURS
    from core.shifts.pairing.output_formatting import dedupe_closed_pairs

    if not history:
        return Counter()
    history.sort(key=lambda e: (e.get("_semantic_order", 10**30), e.get("event_id", "")))
    cleaned, _, _ = _clean_events_df(pd.DataFrame(history))
    events, stats = normalize_events_file(
        cleaned, source_events_csv="effective", file_id=None, file_name=None, source_employee=None,
    )
    if stats["events_valid"] != len(cleaned):
        return None
    if events.empty:
        return Counter()
    events, _ = dedupe_events(events)
    # The closer propagates both raw fields. Carry page refs there in this
    # private frame so printed order and documentary source refs stay intact.
    events = events.assign(event_raw=events["_coverage_ref"])
    partial = events_to_partial_pairs(events)
    issues = Counter(partial.entry_raw.dropna()) + Counter(partial.exit_raw.dropna())
    closer = PairsCloser(max_gap_hours=DEFAULT_MAX_GAP_HOURS, preserve_exit_raw=True)
    closed, _ = dedupe_closed_pairs(closer.close(partial))
    positive = closed.loc[closed.exit_ts > closed.entry_ts]
    issues.subtract(positive.entry_raw)
    issues.subtract(positive.exit_raw)
    return +issues


# Locate printed occurrences without consulting event values or review answers.
_WEEK = re.compile(r"(?:lu(?:n(?:edi)?)?|ma(?:r(?:tedi)?)?|me(?:r(?:coledi)?)?|gi(?:o(?:vedi)?)?"
                   r"|ve(?:n(?:erdi)?)?|sa(?:b(?:ato)?)?|do(?:m(?:enica)?)?)\*?")
_DAY = re.compile(r"(\d{1,2})(?:/(\d{2})(?:/(\d{2}|\d{4}))?)?")
_LABEL = re.compile(r"(ent(?:rata)?|usc(?:ita)?)\.?\d*", re.I)
_STAMP = re.compile(r"([EU])?(\d{1,2}[:.,]\d{2}|\d{4})(?:\[\d*\]|-\d+|[a-z*#])*", re.I)
_EXPLICIT = re.compile(r"[EU]\s*\d", re.I)
_LOOSE_MARKER = re.compile(r"(?<![a-z])[EU]\W*\d", re.I)


def _summary_label(row, end):
    """Recognize only adjacent glyphs of labels in the area below the calendar."""
    if end + 1 == len(row):
        return False
    for start in range(max(0, end - 6), end):
        parts = row[start:end + 1]
        if ("".join(w["text"] for w in parts).lower() in {"ore", "ridotte"}
                and all(abs(b["x0"] - a["x1"]) <= 1 for a, b in zip(parts, parts[1:]))
                and row[end + 1]["x0"] - row[end]["x1"] > row[end]["x1"] - row[end]["x0"]):
            return True
    return False


def _unbound_marker(row, *, footer=False):
    """A detached sign or a marked clock outside the calendar can hide a punch."""
    for i, word in enumerate(row):
        text = word["text"].strip()
        if _LOOSE_MARKER.search(text):
            return True
        if text.strip("*#").upper() not in {"E", "U"}:
            continue
        if footer and _summary_label(row, i):
            continue
        if i + 1 == len(row):
            return True
        following = row[i + 1]["text"].strip()
        if re.match(r"\W*\d", following):
            return True
    return False


def _calendar_prefix(row, period):
    """Read the printed day and weekday at left, never digits from a clock."""
    weekday = day = None
    for end, word in enumerate(row[:2], 1):
        text = word["text"].lower().replace("ì", "i").strip()
        match = re.fullmatch(r"([a-z]+\*?)(\d{2})", text)
        if match and _WEEK.fullmatch(match[1]):
            weekday, day = match[1][:2], _DAY.fullmatch(match[2])
        elif _WEEK.fullmatch(text):
            weekday = text[:2]
        elif _DAY.fullmatch(text):
            day = _DAY.fullmatch(text)
        else:
            break
        if weekday and day:
            when = date.fromisoformat(f"{period}-{int(day[1]):02}")
            if (weekday != ("lu", "ma", "me", "gi", "ve", "sa", "do")[when.weekday()]
                    or day[2] and int(day[2]) != when.month
                    or day[3] and not str(when.year).endswith(day[3])):
                raise ValueError("calendar_conflict")
            return when, end


def _native_band(row):
    """Return left/right limits and explicit header positions, in saved points."""
    labels = [(w, m[1][0].upper()) for w in row if (m := _LABEL.fullmatch(w["text"]))]
    if len(labels) >= 2:
        if [k for _, k in labels] != ["E", "U"] * (len(labels) // 2):
            raise ValueError("ambiguous_headers")
        centers = [((w["x0"] + w["x1"]) / 2, k) for w, k in labels]
        gaps = [b[0] - a[0] for a, b in zip(centers, centers[1:])]
        if min(gaps) <= 0 or max(gaps) > min(gaps) * 2:
            raise ValueError("header_spacing")
        limits = [centers[0][0] - gaps[0] / 2]
        limits.extend((a[0] + b[0]) / 2 for a, b in zip(centers, centers[1:]))
        limits.append(centers[-1][0] + gaps[-1] / 2)
        return limits[0], limits[-1], list(zip(limits, limits[1:], [k for _, k in labels]))
    for j, w in enumerate(row):
        if j <= 2 and w["text"].lower() in {"timbrature", "transiti"}:
            for k, tail in enumerate(row[j+1:], j+1):
                label = tail["text"].lower()
                if (label.startswith(("mensa", "giustific", "lavorat", "causal", "ore"))
                        or label in {"giustif.", "giustif"}):
                    left = w["x0"] if w["text"].lower() == "transiti" else 0
                    if tail["text"].lower().startswith("mensa") and row[k-1]["text"].lower() == "timbr.":
                        tail = row[k-1]
                    return left, tail["x0"], []



def _native_tokens(body):
    """Join split HH : MM only with a tight gap in the same row."""
    i = 0
    while i < len(body):
        w = body[i]
        parts = body[i:i + 3]
        if (len(parts) == 3 and re.fullmatch(r"\d{1,2}", w["text"])
                and parts[1]["text"] in (":", ".", ",") and re.fullmatch(r"\d{2}", parts[2]["text"])):
            if any(not 0 <= b["x0"] - a["x1"] <= (w["y1"] - w["y0"]) / 2
                   for a, b in zip(parts, parts[1:])):
                raise ValueError("split_spacing")
            yield dict(w, x1=parts[-1]["x1"], text="".join(p["text"] for p in parts)), [p["word_index"] for p in parts]
            i += 3
        else:
            yield w, [w["word_index"]]
            i += 1


def _native_cells(body, band):
    """Yield (word IDs, direction, time) once per physical occurrence."""
    from core.events.extraction.parsers.punch_columns import compact_clock, parse_time

    left, right, columns = band
    pending = None
    occupied = set()
    for word, indices in _native_tokens(body):
        x, y = word["x0"], word["x1"]
        text = word["text"].strip()
        if x >= right or y <= left:
            if _LOOSE_MARKER.search(text) or text.strip("*#").upper() in ("E", "U"):
                raise ValueError("marker_outside_band")
            continue
        if x < left or y > right:
            raise ValueError("crossing_boundary")
        if text.upper() in ("E", "U"):
            if pending:
                raise ValueError("unbound_direction")
            pending = word
            continue
        if not pending and not columns and re.fullmatch(r"(?:[EU]\d{4}){2,}", text, re.I):
            for marker, digits in re.findall(r"([EU])(\d{4})", text, re.I):
                value = compact_clock(digits)
                if not value:
                    raise ValueError("invalid_clock")
                yield tuple(indices), marker.upper(), value[0]
            continue
        match = _STAMP.fullmatch(text)
        if not match:
            if pending or (re.search(r"\d", text) and not re.fullmatch(r"-\d{1,4}", text)):
                raise ValueError("unknown_cell")
            continue
        sign, raw = match.groups()
        clock = compact_clock(raw) if raw.isdigit() else parse_time(raw)
        if not clock:
            raise ValueError("invalid_clock")
        if pending:
            if sign or not 0 <= x - pending["x1"] <= 2 * (y - x):
                raise ValueError("marker_spacing")
            sign = pending["text"]
            indices.insert(0, pending["word_index"])
            pending = None
        if columns:
            slots = [(a, k) for a, b, k in columns if a <= x and y <= b]
            if len(slots) != 1 or slots[0][0] in occupied or sign and sign.upper() != slots[0][1]:
                raise ValueError("column_conflict")
            slot, sign = slots[0]
            occupied.add(slot)
        if not sign:
            raise ValueError("missing_direction")
        yield tuple(indices), sign.upper(), clock[0]
    if pending:
        raise ValueError("unbound_direction")


def _continued_markers(header, previous, offset, row, following):
    """Only inherit a day for a wrapped punch row bounded by two calendar rows."""
    if (len(header) < 2 or header[0]["text"].lower() not in {"gg", "giorno"}
            or header[1]["text"].lower() != "timbrature" or len(previous) <= offset):
        return False
    first, wrapped = previous[offset], row[0]
    if not (_EXPLICIT.match(first["text"]) and _EXPLICIT.match(wrapped["text"])):
        return False
    # The first punch must restart in the same column, clear of the day label.
    column = header[1]
    glyph = (column["x1"] - column["x0"]) / len(column["text"])
    if (not column["x0"] <= wrapped["x0"] < column["x1"]
            or wrapped["x0"] < previous[offset - 1]["x1"]
            or abs(wrapped["x0"] - first["x0"]) > glyph):
        return False
    above = min(w["y0"] for w in row) - max(w["y1"] for w in previous)
    below = min(w["y0"] for w in following) - max(w["y1"] for w in row)
    return 0 <= above <= min(below, wrapped["y1"] - wrapped["y0"])


def _coded_label(row, header, right, anchored):
    """A complete non-clock label inside an explicit punch band, never a loose code."""
    if (len(header) < 2 or header[0]["text"].lower() not in {"giorno", "gg"}
            or header[1]["text"].lower() != "timbrature"):
        return False
    phrase = [w for w in row if w["x0"] < right]
    # A centered Timbrature heading is narrower than its column. The date
    # column and the first accounting header delimit the actual punch area.
    left = header[0]["x1"] if header[0]["text"].lower() == "giorno" else header[1]["x0"]
    if not phrase or any(w["x0"] < left or w["x1"] > right
                         or w["word_index"] in anchored for w in phrase):
        return False
    text = " ".join(w["text"].strip() for w in phrase)
    m = re.fullmatch(r"[a-z][a-z *'./àèéìòù\-]*\s*\((\d{3,5})\)", text, re.I)
    if not m or not re.search("[a-z]{2}", text, re.I) or re.search(r"(?<![a-z])[EU](?![a-z])", text, re.I):
        return False
    from core.events.extraction.parsers.punch_columns import compact_clock

    return len(m[1]) != 4 or not compact_clock(m[1])


def _month_summary(rows, last):
    """Only recognize a separate accounting section beyond the last dated row."""
    for i in range(last + 1, min(last + 4, len(rows))):
        labels = {w["text"].lower().strip(":.,") for w in rows[i]}
        if {"ferie", "residuo", "riepilogo"} <= labels or {"debito", "mensile", "ore"} <= labels:
            return i
    return len(rows)


def _native_grid(page, *, anchored=None, whole_month=False, printed_days_only=False, alias_totals=False,
                 printed_labels=False):
    record = page["page_record"]
    ctx = page["integration_context"]
    period = ctx["period"]
    if (record.get("year_month_source") not in {"text", "header", "movement_dates"}
            or period != f"{int(record['page_year']):04}-{int(record['page_month']):02}"):
        raise ValueError("unknown_period")
    lines = defaultdict(list)
    identities = set()
    for w in ctx["spatial_context"]["words"]:
        if (w.get("confidence") is not None or not w.get("line_id") or type(w["word_index"]) is not int
                or w["word_index"] in identities
                or not w["x0"] < w["x1"] or not w["y0"] < w["y1"]):
            raise ValueError("invalid_words")
        lines[w["line_id"]].append(w)
        identities.add(w["word_index"])
    rows = [sorted(v, key=lambda w: w["x0"]) for v in lines.values()]
    rows.sort(key=lambda v: min(w["y0"] for w in v))
    headers = [(i, band) for i, row in enumerate(rows) if (band := _native_band(row))]
    numbered = False
    if printed_labels and not headers:
        from core.workspace.native_numbered_columns import numbered_columns

        headers = [(i, band) for i, row in enumerate(rows) if (band := numbered_columns(row))]
        numbered = bool(headers)
    if len(headers) > 1:
        raise ValueError("unbound_table")
    start, band = headers[0] if headers else (-1, (0, float("inf"), []))
    if any(_unbound_marker(row) for row in rows[:max(start, 0)]):
        raise ValueError("outside_table")
    days = {}
    for i, row in enumerate(rows[start+1:], start + 1):
        if (label := _calendar_prefix(row, period)):
            days[i] = label
    if len(days) < 2:
        raise ValueError("calendar_missing")
    printed = [x for x, _ in days.values()]
    if any((b - a).days != 1 for a, b in zip(printed, printed[1:])):
        raise ValueError("calendar_gap")
    first, last = min(days), max(days)
    if whole_month:
        from calendar import monthrange
        from core.events.extraction.saved_frame import valid_frame

        if (anchored is None or not headers or _unbound_marker(rows[start])
                or record["year_month_source"] not in {"text", "header"}
                or not valid_frame(ctx["spatial_context"])
                or len(printed) != monthrange(printed[0].year, printed[0].month)[1]):
            raise ValueError("unverified_month")
        summary = _month_summary(rows, last)
    totals = set()
    if alias_totals:
        from core.workspace.native_accounting import accounting_rows

        totals = accounting_rows(rows, last, band, anchored)
    labels = set()
    series = set()
    if numbered:
        from core.workspace.native_numbered_columns import numbered_balances

        series = numbered_balances(rows, start, days, anchored)
        if not series:
            raise ValueError("unverified_numbered")
    shift, balances = set(), set()
    if printed_labels and headers and anchored:
        from core.workspace.native_balances import balance_rows
        from core.workspace.native_labels import printed_notes, shift_pairs

        balances = balance_rows(rows, start, days, band, anchored)
        if not balances:
            shift = shift_pairs(rows, start, days, band, anchored)
            labels, statement = printed_notes(rows, start, days, band, anchored)
            totals.update(statement)
    result = []
    for i, row in enumerate(rows[start+1:], start + 1):
        if i in series:
            # Exclude only the verified conjunction, still check the number and every later word.
            row = row[2:]
        if i in balances:
            continue
        if i in shift:
            # Only the independently verified final Turni code. All clocks remain.
            row = row[:-1]
        if anchored is not None and headers and first <= i <= last and not band[2]:
            offset = days[i][1] if i in days else 0
            if i in labels or _coded_label(row[offset:], rows[start], band[1], anchored):
                if _unbound_marker(row[offset:]):
                    raise ValueError("unbound_marker")
                continue
        if i in days:
            day, offset = days[i]
        elif (not printed_days_only and headers and i - 1 in days and i + 1 in days
              and _continued_markers(rows[start], rows[i - 1], days[i - 1][1], row, rows[i + 1])):
            day, offset = days[i - 1][0], 0
        else:
            inside = [w for w in row if w["x0"] < band[1] and w["x1"] > band[0]]
            if _unbound_marker(row, footer=i > last + 1):
                raise ValueError("unbound_marker")
            if i not in totals and anchored is not None and (band[2] or whole_month) and any(
                    _STAMP.fullmatch(w["text"]) for w, _ in _native_tokens(inside)):
                if (not whole_month or i < summary
                        or sum(bool(re.search("[a-z]{3}", w["text"], re.I)) for w in row) < 2):
                    raise ValueError("unbound_column_clock")
            if i in (first - 1, last + 1) and any(
                    _STAMP.fullmatch(w["text"]) for w, _ in _native_tokens(inside)):
                raise ValueError("edge_clock")
            if first < i < last and any(
                    re.search(r"\d", w["text"]) and not re.fullmatch(r"-\d{1,4}", w["text"])
                    or w["text"].upper() in ("E", "U") for w in inside):
                raise ValueError("unbound_line")
            continue
        if (whole_month or printed_days_only) and i in days:
            occupied = row[:offset] + [w for w in row[offset:] if w["x0"] < band[1] and w["x1"] > band[0]]
            if max(w["y0"] for w in occupied) >= min(w["y1"] for w in occupied):
                raise ValueError("row_alignment")
        for indices, sign, clock in _native_cells(row[offset:], band):
            result.append((indices, (day.isoformat(), sign, clock)))
    if not result:
        raise ValueError("empty_unverified")
    return result, "columns" if band[2] else ("markers" if headers else "dated_lines")

def document_stamps(events):
    from core.integration.revision_values import event_attributes
    from core.integration.validation import event_minute

    for entity in events:
        attrs = event_attributes(entity)
        if event_minute(attrs) != entity["value"]["event_ts"][:16].replace("T", " "):
            raise ValueError("event minute differs from date")
        yield attrs["date"], attrs["direction"], attrs["time"]


def native_proposals(page, events, *, verify_bound=False, whole_month=False, printed_days_only=False,
                     alias_totals=False, printed_labels=False):
    """Match only at the physical word, with multiplicity. Never mutate the page."""
    from core.integration.validation import event_minute

    if any(not isinstance(e.get("anchor"), dict) for e in events):
        return dict(status="hold", reason="anchor", changes=[])
    try:
        if printed_labels and (not verify_bound or printed_days_only or not (whole_month or alias_totals)):
            raise ValueError("unverified_labels")
        if alias_totals and (not verify_bound or whole_month or printed_days_only):
            raise ValueError("unverified_alias")
        if (whole_month or printed_days_only) and not verify_bound:
            raise ValueError("unverified_month")
        if verify_bound:
            anchored = {i for e in events for i in ((e.get("anchor") or {}).get("word_indices") or [])}
            cells, method = _native_grid(page, anchored=anchored, whole_month=whole_month,
                                         printed_days_only=printed_days_only, alias_totals=alias_totals,
                                         printed_labels=printed_labels)
        else:
            cells, method = _native_grid(page)
    except ValueError as exc:
        reason = str(exc) if re.fullmatch("[a-z_]+", str(exc)) else "invalid_calendar"
        return dict(status="hold", reason=reason, changes=[])
    layout = page["geometry"]["layout_revision"]
    by_word = {}
    positions_by_id = {}
    actual = list(document_stamps(events))
    for e, value in zip(events, actual):
        a = e["anchor"]
        if (not layout or a.get("layout_revision") != layout or a.get("method") != "tokens"
                or not a.get("word_indices")):
            return dict(status="hold", reason="anchor", changes=[])
        positions_by_id[e["id"]] = set(a["word_indices"])
        for k in a["word_indices"]:
            if verify_bound and (type(k) is not int or k < 0):
                return dict(status="hold", reason="anchor", changes=[])
            if k in by_word:
                return dict(status="hold", reason="shared_position", changes=[])
            by_word[k] = (e["id"], value)
    amendments = []
    used = set()
    printed = Counter(t for _, t in cells)
    # A printed 24:00 and the next day's 00:00 can share a minute and even
    # a direction. The identity here is the printed occurrence, not a shift.
    midnight = {t: event_minute(dict(date=t[0], time=t[2]))
                for t in printed if t[2] in {"00:00", "24:00"}}
    instants = Counter((minute, t[1]) for t, minute in midnight.items())
    positions = Counter(k for indices, _ in cells for k in indices) if midnight else {}
    for indices, stamp in cells:
        hits = {by_word[k] for k in indices if k in by_word}
        if len(hits) > 1:
            return dict(status="hold", reason="ambiguous_position", changes=[])
        if hits:
            ident, old = hits.pop()
            if verify_bound and positions_by_id[ident] != set(indices):
                return dict(status="hold", reason="partial_anchor", changes=[])
            if ident in used:
                return dict(status="hold", reason="reused_event", changes=[])
            used.add(ident)
            if old == stamp:
                continue
            if (old[1:] != stamp[1:] or old[0][:7] != stamp[0][:7]
                    or old in printed or actual.count(old) != 1):
                return dict(status="hold", reason="conflict", changes=[])
        else:
            ident = old = None
        if stamp in actual or printed[stamp] != 1 or (stamp in midnight and old):
            return dict(status="hold", reason="repetition_or_boundary", changes=[])
        change = dict(action="date" if old else "add", target=ident,
                      before=old, after=stamp, words=indices)
        if stamp in midnight:
            if not layout or not indices or any(k < 0 or positions[k] != 1 for k in indices):
                return dict(status="hold", reason="midnight_anchor", changes=[])
            minute = midnight[stamp]
            change.update(documentary_only=True, effective_minute=minute,
                          same_minute_direction=instants[minute, stamp[1]] > 1)
        amendments.append(change)
    if len(used) != len(events):
        return dict(status="hold", reason="unmatched_event", changes=[])
    return dict(status="proposal" if amendments else "text_match", method=method,
                occurrences=len(cells), changes=amendments)
