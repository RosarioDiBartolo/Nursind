"""Conservative page-level evidence independent of the selected parser.

Coordinates are PDF points, top-left origin. An unrecognized clock is not
automatically a punch: explicit E/U or a detected punch column is required.
"""
from __future__ import annotations

import re
from core.parsing import parse_day_header, normalize_text, extract_events
from .parsers.punch_columns import parse_time
from .parsers.column_punches import _header, _clock_groups
from .parsers.structural_rows import daily_header, daily_rows
from .models import DocumentLine
from .parsers.explicit_punches import explicit_signals
from .table_geometry import infer_punch_grid

CLOCK = re.compile(r"^(?:[01]?\d|2[0-3])[:.,][0-5]\d$|^24[:.,]00$")
EXPLICIT = re.compile(r"(?<!\w)([EU])\s*[:=-]?\s*(\d{1,2}[:.,][0-5]\d)(?!\d)", re.I)
DAY = re.compile(r"^\s*(?:0?[1-9]|[12]\d|3[01])\s+[LMGVSD](?:\s|$)", re.I)
DATE = re.compile(r"^\s*\d{1,2}[/.-]\d{1,2}[/.-]\d{2,4}\b")
ATTENDANCE = re.compile(r"\b(timbratur\w*|cartellino|rilevazione presenze|situazione mensile presenze|orologio presenza)\b")
ADMIN = re.compile(r"\b(messa in mora|delega sindacale|carta di identit[aà]|contratto di lavoro|diffida|cedolino)\b")
ABSENCE = re.compile(r"\b(ferie|riposo|malattia|assenza|congedo|festivo|permesso)\b")

def bbox(item):
    try:
        box = [float(item[k]) for k in ("x0", "y0", "x1", "y1")]
    except (KeyError, TypeError, ValueError):
        return None
    return box if box[2] > box[0] and box[3] > box[1] else None

def analyze_page(layout, text, extraction_error=False, extraction_meta=None):
    lines = layout.get("lines") or []
    words = {w.get("word_index"): w for w in layout.get("words", [])}
    rows, punches, uncertain, labels = [], [], [], []
    columns = ()
    attendance = bool(ATTENDANCE.search(normalize_text(text)))
    admin = bool(ADMIN.search(normalize_text(text)))
    absence_rows = 0
    prose_lines = 0
    clock_signals = 0
    unclassified_clock_signals = 0
    accounting_clock_signals = 0
    headers = []
    column_labels = []
    views = [DocumentLine(index, str(line.get("text") or ""), 0,
                          len(str(line.get("text") or "")), line_id=line.get("line_id"),
                          words=tuple(words[i] for i in line.get("word_indices", []) if i in words))
             for index,line in enumerate(lines)]
    structural = {id(view): (day,dow) for view,day,dow in daily_rows(views)}
    for line, view in zip(lines, views):
        raw = str(line.get("text") or "")
        lid = line.get("line_id")
        lw = [words[i] for i in line.get("word_indices", []) if i in words]
        prose_lines += int(len(raw.split()) >= 8 and len(raw) >= 50)
        detected = _header(view)
        if detected:
            columns = detected
            punch_columns = [(center, direction) for center,direction,_ in detected if direction]
            labels.append(dict(kind="punch_header", text=raw, line_id=lid, bbox=bbox(line)))
            headers.append(dict(line_id=lid, centers=[x for x,_ in punch_columns],
                                directions=[d for _,d in punch_columns], bbox=bbox(line)))
            for center, direction in punch_columns:
                nearest = min(lw, key=lambda w: abs((float(w["x0"])+float(w["x1"]))/2-center))
                column_labels.append(dict(kind="punch_column_header", text=nearest["text"],
                                          direction=direction, center=center,
                                          line_id=lid, bbox=bbox(nearest)))
        daily = id(view) in structural or bool(DATE.match(raw))
        explicit_by_word = {}
        # Shared lexical E/U recognition is independent of document routing and
        # row acceptance. It also handles compact E0650 and attached markers.
        for event in explicit_signals(view, day=1, dow=""):
            index = event.source_word_end
            if index is None or index >= len(lw):
                uncertain.append(dict(kind="explicit_signal", line_id=lid, text=event.event_raw,
                                      bbox=bbox(line)))
                continue
            explicit_by_word.setdefault(index, []).append(event)
        if daily:
            rows.append(dict(kind="daily_row", line_id=lid, text=raw, bbox=bbox(line)))
            absence_rows += int(bool(ABSENCE.search(normalize_text(raw))))
        clocks = {}
        for group, clock in _clock_groups(view):
            indices = [i for i,_ in group]
            boxes = [bbox(w) for _,w in group]
            if any(box is None for box in boxes):
                continue
            box = [min(b[0] for b in boxes),min(b[1] for b in boxes),
                   max(b[2] for b in boxes),max(b[3] for b in boxes)]
            clocks[max(indices)] = (clock, box, " ".join(str(w["text"]) for _,w in group))
        for i, word in enumerate(lw):
            token = str(word.get("text") or "")
            clock_data = clocks.get(i)
            if clock_data is None and i not in explicit_by_word:
                continue
            clock, box, token = clock_data or (None,bbox(word),token)
            clock_signals += 1
            kind = None
            if i in explicit_by_word:
                for event in explicit_by_word[i]:
                    coords = [event.source_bbox_x0,event.source_bbox_y0,event.source_bbox_x1,event.source_bbox_y1]
                    punches.append(dict(kind="punch_candidate",line_id=lid,word_index=i,
                                        text=event.event_raw,time=event.event_time_hhmm,
                                        direction=event.event_kind,bbox=coords if all(v is not None for v in coords) else box,
                                        source_origin=event.source_origin))
                continue
            # A bare adjacent E/U in reading order is not sufficient: the
            # shared explicit recognizer already validates physical proximity.
            accounting = False
            if kind is None and columns and daily and box:
                center = (box[0] + box[2]) / 2
                slot = min(range(len(columns)), key=lambda j: abs(columns[j][0] - center))
                x, direction, _ = columns[slot]
                gap = min(abs(x - other[0]) for j, other in enumerate(columns) if j != slot)
                if abs(x - center) < gap * .48:
                    kind = direction
                    accounting = direction is None
            evidence = dict(kind="punch_candidate", line_id=lid, word_index=i,
                            text=token, time=clock, direction=kind, bbox=box)
            if kind:
                punches.append(evidence)
            elif daily:
                # A clock-shaped value is not a punch without positive
                # evidence of direction or membership in a punch column.
                # Accounting values and unclassified clocks must not inflate
                # missing-punch counts or create candidate overlays.
                if accounting:
                    accounting_clock_signals += 1
                else:
                    unclassified_clock_signals += 1
        # Explicit markers can be embedded in a single OCR word. Keep unmatched
        # textual signals as uncertain rather than inventing their geometry.
        if EXPLICIT.search(raw) and not any(p["line_id"] == lid for p in punches):
            uncertain.append(dict(kind="explicit_signal", line_id=lid, text=raw, bbox=bbox(line)))
    meta = extraction_meta or {}
    native = meta.get("method") == "native" or meta.get("has_text_layer") is True
    # Prose is a strong exclusion signal only with native text and no clock,
    # day, attendance or table evidence. OCR-only exclusions stay conservative.
    prose = native and prose_lines >= 5 and len(text.split()) >= 80 and not clock_signals
    if extraction_error or not text.strip():
        relevance = "unknown"
    elif attendance or columns or punches or len(rows) >= 3 or EXPLICIT.search(text) or extract_events(text):
        relevance = "attendance"
    elif (admin or prose) and not rows and not uncertain and not layout.get("tables") and not clock_signals and len(text.split()) >= 20:
        relevance = "non_attendance"
    else:
        relevance = "unknown"
    return dict(relevance=relevance, rows=rows, punches=punches,
                uncertain=uncertain, labels=labels, columns=column_labels, headers=headers,
                inferred_tables=infer_punch_grid(headers, rows, layout.get("width")),
                signals={"administrative_terms": admin, "attendance_terms": attendance,
                         "prose_lines": prose_lines, "clock_signals": clock_signals,
                         "unclassified_clock_signals": unclassified_clock_signals,
                         "accounting_clock_signals": accounting_clock_signals,
                         "table_present": bool(layout.get("tables")), "native_text": native},
                has_absence=bool(rows) and absence_rows == len(rows))

def validate_page(evidence, parsed_rows, events, legacy_decision, extraction_error=False):
    parsed_ids = {row.line.line_id for row in parsed_rows if row.line.line_id}
    parsed_by_line = {}
    for row in parsed_rows:
        parsed_by_line.setdefault(row.line.line_id, []).extend(row.events)
    matched_rows = sum(r["line_id"] in parsed_ids for r in evidence["rows"])
    # Match each physical source anchor only once; equal times alone are not proof.
    candidates = evidence["punches"]
    used = set()
    for candidate in candidates:
        candidate["status"] = "unresolved"
        anchor_events = [e for e in parsed_by_line.get(candidate["line_id"], [])
                         if e.source_word_start is not None and
                         e.source_word_start <= candidate["word_index"] <=
                         (e.source_word_end if e.source_word_end is not None else e.source_word_start)]
        if candidate["line_id"] not in parsed_ids:
            candidate["reason"] = "unrecognized_daily_row"
        elif anchor_events:
            candidate["reason"] = legacy_decision if legacy_decision.startswith("error_") else "event_rejected_before_output"
        else:
            candidate["reason"] = "no_matching_source_event"
        for i, event in enumerate(events):
            if i in used:
                continue
            ref = str(event.get("source_event_ref") or "")
            anchor = re.search(r":w(\d+)(?:-(\d+))?$", ref)
            if not anchor:
                continue
            start, end = int(anchor[1]), int(anchor[2] or anchor[1])
            same_anchor = (candidate["line_id"] and candidate["line_id"] == event.get("source_line_id")
                           and start <= candidate["word_index"] <= end)
            if same_anchor and (candidate["time"] != event.get("event_time_hhmm")
                                or candidate["direction"] != event.get("event_kind")):
                candidate["status"] = "conflict"
                candidate["reason"] = "time_or_direction_conflict"
            if same_anchor and candidate["time"] == event.get("event_time_hhmm") and candidate["direction"] == event.get("event_kind"):
                used.add(i)
                candidate["status"] = "matched"
                candidate["reason"] = None
                candidate["event_id"] = event.get("event_id")
                break
    missing = sum(p["status"] != "matched" for p in candidates)
    direction_resolved = sum(bool(p.get("direction")) for p in candidates)
    dated = sum(bool(events[i].get("event_ts")) for i in used)
    reasons = []
    if extraction_error:
        state = "EXTRACTION_ERROR"
    elif legacy_decision == "error_parser_exception":
        state = "PARSER_ERROR"
    elif any(p["status"] == "conflict" for p in candidates):
        state = "AMBIGUOUS"
        reasons.append("conflicting_source_event")
    elif legacy_decision.startswith("error"):
        state = "PARTIAL" if events else "UNRECOGNIZED"
        reasons.append(legacy_decision)
    elif evidence["relevance"] == "non_attendance" and not events:
        state = "NON_ATTENDANCE"
    elif missing or evidence["uncertain"] or matched_rows < len(evidence["rows"]):
        state = "PARTIAL" if events else "UNRECOGNIZED"
    elif events and candidates and len(used) == len(events) and dated == len(events):
        state = "COMPLETE"
    elif not events and evidence["has_absence"] and evidence["rows"] and matched_rows == len(evidence["rows"]):
        state = "EMPTY_VALID"
    else:
        state = "PARTIAL" if events else "UNRECOGNIZED"
    if dated < len(used):
        reasons.append("missing_event_timestamp")
    if missing:
        reasons.append("unmatched_punch_candidates")
    if evidence["uncertain"]:
        reasons.append("uncertain_clock_signals")
    if matched_rows < len(evidence["rows"]):
        reasons.append("unmatched_daily_rows")
    def ratio(a, b):
        return round(a / b, 6) if b else None
    return dict(quality_state=state, attendance_relevance=evidence["relevance"],
                review_required=state not in {"COMPLETE", "EMPTY_VALID", "NON_ATTENDANCE"},
                row_coverage=ratio(matched_rows, len(evidence["rows"])),
                punch_coverage=ratio(len(used), len(candidates)),
                event_support=ratio(len(used), len(events)),
                direction_coverage=ratio(direction_resolved, len(candidates) + len(evidence["uncertain"])),
                date_coverage=ratio(dated, len(candidates)),
                candidate_punches=len(candidates), unmatched_punches=missing,
                uncertain_signals=len(evidence["uncertain"]),
                quality_reasons=";".join(reasons))
