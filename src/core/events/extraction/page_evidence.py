"""Conservative page-level evidence independent of the selected parser.

Coordinates are PDF points, top-left origin. An unrecognized clock is not
automatically a punch: explicit E/U or a detected punch column is required.
"""
from __future__ import annotations

import re
from collections import Counter
from dataclasses import replace
from core.parsing import normalize_text
from .parsers.column_geometry import body_lines, calendar_header, inspect_header, punch_bands
from .parsers.weekday_short_date import date_rows as weekday_short_dates, QUALIFIED_CLOCK
from .parsers.delimited_punches import scan
from .parsers.column_punches import _clock_groups, accounting_event, _repair_group, unresolved_clock_fragments, _observed_slot, COMPACT_NORMALIZATION
from .parsers.weekday_only_grid import prove as weekday_grid_proof
from .parsers.column_punches import compact_rejection, weekday_grid_clock_groups, weekday_grid_slot_support, _grid_slot
from .parsers.structural_rows import (daily_rows, summary_line, summary_regions,
    probable_daily_prefix, daily_table_header, explicit_clock_prefix, _spatial_text, _bbox as line_bbox)
from .parsers.movement_list import has_movement_record, labelled_movement_rows
from .parsers.common import iter_preferred_lines
from .parsers.explicit_punches import extra_o_repairs, explicit_signals
from .parsers.short_date_rows import SHORT_DAY, MALFORMED as MALFORMED_SHORT_DATE_PUNCH
from .parsers.punch_regions import labelled_region, accounting_box, centered_punch_region, multi_heading_punch_region
from .page_relevance import (accounting_continuation, accounting_document,
    administrative_form, native_layout, header_print_timestamp)
from .empty_page_evidence import empty_punch_region
from .table_geometry import infer_punch_grid
from .ocr_token_evidence import accounting_slot, unresolved_tokens

CLOCK = re.compile(r"^(?:[01]?\d|2[0-3])[:.,][0-5]\d$|^24[:.,]00$")
DATE = re.compile(r"^\s*\d{1,2}[/.-]\d{1,2}[/.-]\d{2,4}\b")
ATTENDANCE = re.compile(r"\b(timbratur\w*|cartellino|rilevazione presenze|situazione mensile presenze|orologio presenza)\b")
ADMIN = re.compile(r"\b(messa in mora|delega sindacale|carta di identit[aà]|contratto di lavoro|diffida|cedolino)\b")
ABSENCE = re.compile(r"\b(ferie|riposo|malattia|assenza|congedo|festivo|permesso)\b")
ABSENCE_DESCRIPTION = re.compile(
    r"\b(ferie|riposo|malattia|assenza|congedo|festivo|permesso|maternit[aà]|"
    r"interdizione(?:\s+da(?:l)?\s+lavoro)?)\b"
)
_GG_CODE = re.compile(r"GG\s*:\s*([0-9][A-Z0-9]{3,7})(?![A-Z0-9])", re.I)
_LEGEND_ENTRY = re.compile(
    r"^\s*(?:GG\s*:\s*)?([0-9][A-Z0-9]{3,7})\s*(?:[-:–]\s*|\s+)(\S.*)$", re.I
)
# Observed on manually reviewed zero-punch daily rows. These are not global
# translations of employer codes: they only support a blank, labelled punch
# region alongside a geometrically anchored GG justification on every row.
_REVIEWED_GG_CODES = frozenset({"1M101", "3AANT", "3MATE", "3A100"})
_SECTION = re.compile(
    r"(?:giorn[oi]|gg|data|turno|orario|timbrature|transiti|timbr\.?|"
    r"giustificativ[oi]|giust\.?|assenze?|ore|lavorato|mensa|totali?|saldo|"
    r"debito|credito|straord\.?|anomalie)", re.I
)
_JUST_HEADER = re.compile(r"giustificativ[oi]|giust\.?|assenze?", re.I)

def bbox(item):
    try:
        box = [float(item[k]) for k in ("x0", "y0", "x1", "y1")]
    except (KeyError, TypeError, ValueError):
        return None
    return box if box[2] > box[0] and box[3] > box[1] else None

def _coded_absences(views, structural):
    """Recognize coded daily justifications without treating codes as punches.

    Require a labelled punch/justification layout, a known or explained code
    inside the justification column, and a physically empty punch region.
    Never promote an arbitrary GG code or a text-only OCR guess.
    """
    definitions = {}
    for view in views:
        if id(view) in structural:
            continue
        entry = _LEGEND_ENTRY.fullmatch(view.text)
        if entry:
            code, description = entry.groups()
            definitions.setdefault(code.upper(), set()).add(
                bool(ABSENCE_DESCRIPTION.search(normalize_text(description)))
            )
    known = (_REVIEWED_GG_CODES | {code for code, values in definitions.items()
                                   if values == {True}}) - {
        code for code, values in definitions.items() if values != {True}
    }
    regions = None
    supported = {}
    for view in views:
        if summary_line(view.text):
            regions = None
            continue
        ordered = sorted((w for w in view.words if bbox(w)), key=lambda w: float(w["x0"]))
        if id(view) not in structural:
            headings = [w for w in ordered if _SECTION.fullmatch(str(w["text"]).strip())]
            punch = [i for i, w in enumerate(headings)
                     if str(w["text"]).casefold() in {"timbrature", "transiti"}]
            just = [i for i, w in enumerate(headings)
                    if _JUST_HEADER.fullmatch(str(w["text"]).strip())]
            if len(punch) == 1 and len(just) == 1 and punch[0] < just[0]:
                p, j = punch[0], just[0]
                left = float(headings[p]["x0"])
                right = float(headings[p + 1]["x0"])
                just_left = float(headings[j]["x0"])
                just_right = (float(headings[j + 1]["x0"])
                              if j + 1 < len(headings) else float("inf"))
                regions = (left, right, just_left, just_right) if left < right <= just_left < just_right else None
            continue
        if not regions or not ordered:
            continue
        left, right, just_left, just_right = regions
        # Reject any visible non-placeholder token in the punch zone, even
        # if the clock recognizers were unable to interpret it.
        if any(float(w["x0"]) < right and float(w["x1"]) > left
               and not re.fullmatch(r"[|!_.\-–]+", str(w["text"]).strip())
               for w in ordered):
            continue
        # A clock to the left of the labelled punch region is not explained
        # by the accounting columns to its right.
        if any(min(float(w["x0"]) for _, w in group) < left
               for group, _ in _clock_groups(view)):
            continue
        tokens = [w for w in ordered
                  if just_left <= float(w["x0"]) < just_right
                  and float(w["x1"]) <= just_right]
        codes = [code.upper() for code in _GG_CODE.findall(
            " ".join(str(w["text"]) for w in tokens))]
        raw_codes = [code.upper() for code in _GG_CODE.findall(view.text)]
        if codes and Counter(codes) == Counter(raw_codes) and all(code in known for code in codes):
            supported[id(view)] = codes
    return supported


def analyze_page(layout, text, extraction_error=False, extraction_meta=None):
    lines = layout.get("lines") or []
    rows, punches, uncertain, labels = [], [], [], []
    geometry_issues = []
    pending_tokens, attendance_tokens = [], []
    columns = ()
    column_bands = ()
    header_geometry = None
    observed_columns = ()
    punch_region = None
    accounting_region = None
    attendance = bool(ATTENDANCE.search(normalize_text(text)))
    admin = bool(ADMIN.search(normalize_text(text)))
    absence_rows = 0
    prose_lines = 0
    clock_signals = 0
    unclassified_clock_signals = 0
    accounting_clock_signals = 0
    outside_daily_clock_signals = 0
    headers = []
    column_labels = []
    views = iter_preferred_lines({"layout": {"pages": [{**layout, "words": layout.get("words", [])}]},
                                  "document": {"full_text": text}})
    if not lines:
        lines = [{"text": v.text} for v in views]
    movement = has_movement_record("\n".join(view.text for view in views))
    body = body_lines(views)
    structural = {id(view): (day,dow,printed) for view,day,dow,printed in daily_rows(views)}
    weekday_cells = {id(views[i]): value for i,value in weekday_short_dates(views).items()}
    prefix_repairs = extra_o_repairs(views, structural)
    coded_absences = _coded_absences(views, structural)
    grid_diagnostics = {}
    weekday_grid = weekday_grid_proof(views, diagnostics=grid_diagnostics)
    if not weekday_grid and grid_diagnostics.get('weekday_only_candidate'):
        uncertain.append(dict(kind="weekday_calendar", status="unresolved",
                              reason="weekday_calendar_"+grid_diagnostics['hold_reason']))
    inferred_day_lines = {id(views[i]) for i in weekday_grid["rows"]} if weekday_grid else set()
    grid_header = calendar_header(views, weekday_grid)
    grid_left_support = weekday_grid_slot_support(views,grid_header.columns,weekday_grid) if weekday_grid else {}
    summaries = summary_regions(views) - inferred_day_lines
    delimited = scan(views, structural, summaries)
    continuation_parents = {}
    movement_rows = labelled_movement_rows(views)
    movement_events = {}
    for row in movement_rows or ():
        for event in row.events:
            movement_events.setdefault(event.line.line_no, []).append(event)
    movement_lines = {row.line.line_no for row in movement_rows or ()}
    for row in movement_rows or ():
        if row.unresolved_reason:
            uncertain.append(dict(kind="movement_record", line_id=row.line.line_id,
                line_no=row.line.line_no, text=row.line.text, status="unresolved",
                reason=row.unresolved_reason, bbox=line_bbox(row.line)))
    for line, view in zip(lines, views):
        raw = str(line.get("text") or "")
        lid = view.line_id
        lw = view.words
        prose_lines += int(len(raw.split()) >= 8 and len(raw) >= 50)
        if id(view) in summaries or summary_line(raw):
            columns, punch_region = (), None
            column_bands, header_geometry = (), None
            observed_columns = ()
            accounting_region = None
            labels.append(dict(kind="summary", text=raw, line_id=lid, bbox=bbox(line)))
            continue
        # A labelled boundary identifies accounting durations independently of
        # whether they look like HH:MM. Retain the older punch-region detection
        # for layouts whose adjacent label does not prove accounting.
        ordered = sorted(lw, key=lambda w: float(w["x0"]))
        centered = centered_punch_region(view)
        multi_heading = multi_heading_punch_region(view)
        for label, following in zip(ordered, ordered[1:]):
            if str(label.get("text", "")).casefold() in {"timbrature", "transiti"}:
                punch_region = None
                accounting_region = labelled_region(view)
                if centered:
                    punch_region = accounting_region = centered
                elif multi_heading:
                    punch_region = multi_heading
                elif re.fullmatch(r"timbr\.?|giustificativi|lavorato|mensa|assenze|ore",
                                str(following.get("text", "")), re.I):
                    punch_region = float(label["x0"]), float(following["x0"])
        detected = None if centered else (grid_header if grid_header and view is views[weekday_grid["header_index"]] else inspect_header(view, body=body))
        if detected:
            columns = detected.columns
            column_bands = punch_bands(detected)
            header_geometry = detected.geometry
            observed_columns = columns if header_geometry == "observed" else ()
            punch_region = None
            accounting_region = None
            punch_columns = [label for label in detected.labels if label.direction]
            labels.append(dict(kind="punch_header", text=raw, line_id=lid, line_no=view.line_no,
                               bbox=bbox(line), geometry=header_geometry))
            if columns:
                headers.append(dict(line_id=lid, line_no=view.line_no,
                                    centers=[label.center for label in punch_columns],
                                    directions=[label.direction for label in punch_columns], bbox=bbox(line),
                                    geometry=header_geometry))
            elif structural:
                # This is a page-level semantic limitation, not an observed
                # event. Do not turn a header into a punch/date review target.
                geometry_issues.append(dict(kind="punch_column_geometry", line_id=lid, line_no=view.line_no,
                                            text=raw, bbox=bbox(line) or line_bbox(view), status="unresolved",
                                            reason="ambiguous_punch_column_geometry"))
            for label in punch_columns:
                column_labels.append(dict(kind="punch_column_header", text=label.word["text"],
                                          direction=label.direction, center=label.center,
                                          line_id=lid, line_no=view.line_no, bbox=bbox(label.word),
                                          geometry=header_geometry, inferred_center=label.inferred))
        elif daily_table_header(raw):
            observed_columns = ()
        if not detected and daily_table_header(raw) and not (labelled_region(view) or centered):
            accounting_region = None
            punch_region = None
        movement_daily = view.line_no in movement_lines or (movement_rows is None and movement and bool(DATE.match(raw)))
        daily = id(view) in structural or movement_daily
        if not daily and (detected or daily_table_header(raw)):
            continue
        explicit_by_word = {}
        # Shared lexical E/U recognition is independent of document routing and
        # row acceptance. It also handles compact E0650 and attached markers.
        all_signals = (*explicit_signals(view, day=1, dow=""), *prefix_repairs.get(id(view), ()))
        excluded_signals = tuple(e for e in all_signals if accounting_event(e, columns))
        signals = tuple(e for e in all_signals if not accounting_event(e, columns))
        if movement_rows is not None:
            signals = tuple(movement_events.get(view.line_no, ()))
        if not daily:
            for event in signals:
                coords = [event.source_bbox_x0, event.source_bbox_y0,
                          event.source_bbox_x1, event.source_bbox_y1]
                uncertain.append(dict(kind="explicit_signal", line_id=lid, line_no=view.line_no,
                    text=event.event_raw, context=raw, time=event.event_time_hhmm,
                    direction=event.event_kind, word_index=event.source_word_end,
                    char_start=event.match_start, char_end=event.match_end,
                    bbox=coords if all(v is not None for v in coords) else None,
                    status="unresolved", reason="continuation_date_unproven"
                    if structural and (explicit_clock_prefix(raw) or explicit_clock_prefix(_spatial_text(view)))
                    else "unrecognized_daily_row"))
            signals = ()
        for event in signals:
            index = event.source_word_end
            if index is None or index >= len(lw):
                punches.append(dict(kind="punch_candidate", line_id=lid, line_no=view.line_no, text=event.event_raw,
                                    context=raw, word_index=None, char_start=event.match_start,
                                    char_end=event.match_end, time=event.event_time_hhmm,
                                    direction=event.event_kind, bbox=None))
                continue
            explicit_by_word.setdefault(index, []).append(event)
        if daily:
            rows.append(dict(kind="daily_row", line_id=lid, line_no=view.line_no, text=raw, bbox=bbox(line)))
            coded = coded_absences.get(id(view))
            textual = bool(ABSENCE.search(normalize_text(raw)))
            if coded:
                rows[-1]["absence_evidence"] = {"source": "coded_justification", "codes": coded}
            elif textual:
                rows[-1]["absence_evidence"] = {"source": "text"}
            absence_rows += int(bool(coded or textual))
        # A damaged, explicitly marked clock in a daily row remains visible
        # even when none of the lexical strategies can normalize it.
        for i, word in enumerate(lw):
            token = str(word.get("text", ""))
            if (i not in explicit_by_word and
                    (((SHORT_DAY.match(raw) or SHORT_DAY.match(_spatial_text(view)))
                      and MALFORMED_SHORT_DATE_PUNCH.fullmatch(token))
                     or ((daily or probable_daily_prefix(raw)) and
                         re.fullmatch(r"[|!]*[EU]\d{1,2}[:.,][\d?OIl]{2}(?:\[\d*\])?", token, re.I)))):
                uncertain.append(dict(kind="explicit_signal", line_id=lid, line_no=view.line_no,
                                      context=raw, word_index=i, page_word_index=word.get("word_index"),
                                      text=token, bbox=bbox(word), reason="unrecognized_punch_lexeme",
                                      status="unresolved"))
        clocks = {}
        reading = delimited.get(id(view))
        repaired_directions = {}
        if reading and reading.parent:
            parent = reading.parent[0]
            continuation_parents[lid or view.line_no] = {"line_id": parent.line_id, "line_no": parent.line_no}
        movement_word = None
        if movement_rows is None and movement and DATE.match(raw):
            match = re.match(r"^\s*\d{1,2}/\d{1,2}/\d{4}\s+(?:ora\s*:\s*)?(\d{1,2}[:.,]\d{2})(?:\s|$)", raw, re.I)
            if match:
                positions = [i for i,w in enumerate(lw) if w.get("text") == match[1]]
                if len(positions) == 1:
                    movement_word = positions[0]
        suffix_columns = observed_columns if id(view) in structural else ()
        used_clock_words = set()
        qualified_indices = set()
        if id(view) in weekday_cells and observed_columns:
            for i, word in enumerate(lw):
                token = str(word.get("text", ""))
                match = QUALIFIED_CLOCK.fullmatch(token)
                slot = _observed_slot(word, observed_columns)
                if match and slot is not None:
                    used_clock_words.add(i)
                    qualified_indices.add(i)
                    uncertain.append(dict(kind="punch_clock_fragment", line_id=lid, line_no=view.line_no,
                        word_index=i, page_word_index=word.get("word_index"), text=token, context=raw,
                        time=match[1], direction=observed_columns[slot][1], bbox=bbox(word), status="unresolved",
                        reason="qualified_punch_semantics_unverified"))
        normalizations = {}
        clock_groups = (weekday_grid_clock_groups(view, suffix_columns, weekday_grid["pitch"],grid_left_support)
                        if id(view) in inferred_day_lines else ((g,c,None) for g,c in _clock_groups(view,suffix_columns)))
        for group, clock, grid_normalization in clock_groups:
            indices = [i for i,_ in group]
            if qualified_indices.intersection(indices):
                continue
            used_clock_words.update(indices)
            repair = _repair_group(group,suffix_columns)
            if grid_normalization:
                normalizations[max(indices)] = grid_normalization
            elif repair:
                normalizations[max(indices)] = repair[1]
            boxes = [bbox(w) for _,w in group]
            if any(box is None for box in boxes):
                continue
            box = [min(b[0] for b in boxes),min(b[1] for b in boxes),
                   max(b[2] for b in boxes),max(b[3] for b in boxes)]
            clocks[max(indices)] = (clock, box, " ".join(str(w["text"]) for _,w in group),
                                    [w["word_index"] for _, w in group if "word_index" in w])
        if reading and id(view) not in inferred_day_lines:
            for punch in reading.punches:
                i = punch.index
                word = lw[i]
                token, box = word["text"], bbox(word)
                if punch.reason:
                    used_clock_words.add(i)
                    uncertain.append(dict(kind="punch_clock_fragment", line_id=lid, line_no=view.line_no,
                        word_index=i, page_word_index=word.get("word_index"), text=token,
                        context=raw, bbox=box, status="unresolved", reason=punch.reason))
                elif box and (reading.parent or i not in clocks):
                    used_clock_words.add(i)
                    clocks[i] = (punch.clock, box, token, [word["word_index"]] if "word_index" in word else [])
                    normalizations[i] = punch.normalization
                    repaired_directions[i] = ("E", "U")[punch.slot % 2]
        if id(view) in inferred_day_lines and suffix_columns and lw:
            dayword = min(lw,key=lambda w:float(w["x0"]))
            for i,word in enumerate(lw):
                token = str(word.get("text", ""))
                slot = _grid_slot(word, dayword, suffix_columns, weekday_grid["pitch"],grid_left_support)
                joined_slots = (sum(float(word["x0"]) <= cx <= float(word["x1"]) for cx,direction,_ in suffix_columns if direction)
                                if abs((float(word["y0"])+float(word["y1"]))/2-(float(dayword["y0"])+float(dayword["y1"]))/2) <= .40*weekday_grid["pitch"] else 0)
                multi = joined_slots >= 2 and len(re.findall(r"\d",token)) >= 8
                compact = compact_rejection(word, dayword, suffix_columns, weekday_grid["pitch"])
                if i not in used_clock_words and (slot is not None or multi or compact) and re.search(r"\d",token) and len(token.strip())>=2:
                    uncertain.append(dict(kind="punch_clock_fragment", line_id=lid, line_no=view.line_no,
                        word_index=i, page_word_index=word.get("word_index"), text=token, context=raw,
                        bbox=bbox(word), status="unresolved", **({"compact": compact} if compact else {}),
                        reason="weekday_grid_merged_clock_cells" if multi else "weekday_grid_unresolved_clock_cell"))
        if suffix_columns:
            for group, reason in unresolved_clock_fragments(view,suffix_columns,used_clock_words):
                boxes = [bbox(w) for w in group]
                if any(b is None for b in boxes):
                    continue
                coords = [min(b[0] for b in boxes),min(b[1] for b in boxes),max(b[2] for b in boxes),max(b[3] for b in boxes)]
                uncertain.append(dict(kind="punch_clock_fragment",line_id=lid,line_no=view.line_no,
                    text=" ".join(str(w["text"]) for w in group),context=raw,bbox=coords,
                    status="unresolved",reason=reason))
        for i, word in enumerate(lw):
            token = str(word.get("text") or "")
            clock_data = clocks.get(i)
            if clock_data is None and i not in explicit_by_word:
                box = bbox(word)
                if (daily and box and i not in used_clock_words and word.get("word_index") is not None
                        and len(token.strip()) >= 2 and not re.fullmatch(r"[|!_.\-]+", token.strip())
                        and not accounting_box(box, accounting_region) and not accounting_slot(box, columns)):
                    item = dict(line_id=lid, line_no=view.line_no, word_index=i,
                                page_word_index=word["word_index"], word_indices=[word["word_index"]],
                                text=token, context=raw, bbox=box, confidence=word.get("confidence"))
                    bands = (*column_bands, *((punch_region,) if punch_region else ()))
                    pending_tokens.append((item, bands))
                continue
            clock, box, token, clock_indices = clock_data or (None, bbox(word), token, [])
            clock_signals += 1
            kind = None
            if i in explicit_by_word:
                for event in explicit_by_word[i]:
                    coords = [event.source_bbox_x0,event.source_bbox_y0,event.source_bbox_x1,event.source_bbox_y1]
                    punches.append(dict(kind="punch_candidate",line_id=lid, line_no=view.line_no,word_index=i,
                                        context=raw, page_word_index=word.get("word_index"),
                                        word_start=event.source_word_start, word_end=index,
                                        char_start=event.match_start, char_end=event.match_end,
                                        text=event.event_raw,time=event.event_time_hhmm,
                                        direction=event.event_kind,bbox=coords if all(v is not None for v in coords) else box,
                                        source_origin=event.source_origin,
                                        **({"normalized_from": event.normalized_from, "normalization_kind": event.normalization_kind}
                                           if event.normalization_kind else {})))
                continue
            # A bare adjacent E/U in reading order is not sufficient: the
            # shared explicit recognizer already validates physical proximity.
            accounting = daily and accounting_box(box, accounting_region)
            if kind is None and columns and daily and box:
                center = (box[0] + box[2]) / 2
                slot = min(range(len(columns)), key=lambda j: abs(columns[j][0] - center))
                x, direction, _ = columns[slot]
                gap = min(abs(x - other[0]) for j, other in enumerate(columns) if j != slot)
                if abs(x - center) < gap * .48:
                    kind = direction
                    accounting = direction is None
            if kind is None and normalizations.get(i)==COMPACT_NORMALIZATION and box:
                repaired_slot = _observed_slot(word,suffix_columns,compact_left=True)
                if repaired_slot is not None:
                    kind = suffix_columns[repaired_slot][1]
                    accounting = False
            if i in repaired_directions:
                kind = repaired_directions[i]
            evidence = dict(kind="punch_candidate", line_id=lid, line_no=view.line_no, word_index=i,
                            text=token, time=clock, direction=kind, bbox=box)
            evidence.update(page_word_index=word.get("word_index"), word_indices=clock_indices, context=raw)
            if kind:
                if i in normalizations:
                    evidence.update(normalized_from=token, normalization_kind=normalizations[i])
                punches.append(evidence)
            elif i == movement_word:
                evidence.update(source_origin="dated_movement_record")
                punches.append(evidence)
            elif (daily and not accounting and punch_region and box
                  and punch_region[0] <= box[0] < box[2] <= punch_region[1]
                  and CLOCK.fullmatch(token)):
                evidence.update(source_origin="labelled_punch_region")
                punches.append(evidence)
            elif (daily and not accounting and box and CLOCK.fullmatch(token)
                  and any(left <= box[0] < box[2] <= right for left, right in column_bands)):
                # The physical punch region is broader than the strict slot
                # assignment. A clock in that region cannot silently disappear
                # simply because neither engine can establish its direction.
                evidence.update(source_origin="labelled_punch_region", geometry=header_geometry)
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
            else:
                outside_daily_clock_signals += 1
        # Explicit markers can be embedded in a single OCR word. Keep unmatched
        # textual signals as uncertain rather than inventing their geometry.
        # A textual match lost during word association remains independently
        # reviewable. The character interval is not a fabricated word box.
        if daily and movement_rows is None and lw and re.search(r"(?:[EU]\s*[:=(|\-]?\s*\d|\d\s*[EU]\b)", raw, re.I):
            recognized = Counter((e.event_kind, e.event_time_hhmm)
                                 for group in explicit_by_word.values() for e in group)
            recognized.update((e.event_kind, e.event_time_hhmm) for e in excluded_signals)
            for event in explicit_signals(replace(view, words=()), day=1, dow=""):
                key = event.event_kind, event.event_time_hhmm
                if recognized[key]:
                    recognized[key] -= 1
                else:
                    uncertain.append(dict(kind="explicit_signal", line_id=lid, line_no=view.line_no, text=event.event_raw,
                                          time=event.event_time_hhmm, direction=event.event_kind,
                                          char_start=event.match_start, char_end=event.match_end,
                                          context=raw, bbox=None, status="unresolved",
                                          reason="incompatible_source_anchor"))
    for item in unresolved_tokens(pending_tokens, punches, uncertain):
        if item["kind"] == "ambiguous_clock_token":
            uncertain.append(item)
        else:
            attendance_tokens.append(item)
    meta = extraction_meta or {}
    native = meta.get("method") == "native" or meta.get("has_text_layer") is True
    # Positive exclusion is separate from zero-row routing. A payroll or
    # balance signature may contain many duration-shaped values and a print
    # timestamp; neither establishes attendance. A credible daily/movement
    # signal (including a signal hidden in a summary region) vetoes exclusion.
    family = accounting_document(text) if native_layout(meta) else None
    if (family is None and native_layout(meta) and not extraction_error and not rows and not punches
            and not uncertain and not movement and not column_labels and not geometry_issues
            and accounting_continuation(views, layout)):
        family = "monthly_accounting_continuation"
    if (family is None and not extraction_error and not rows and not punches
            and not uncertain and not movement and not column_labels and not geometry_issues):
        family = administrative_form(layout, text, views, meta)
    leading_text = "\n".join(view.text for view in views[:8])
    exclusion = (family and not weekday_cells and not rows and not punches and not uncertain and not movement
                 and not any((probable_daily_prefix(view.text)
                              and not (i < 3 and header_print_timestamp(view.text, leading_text)))
                             or explicit_signals(view, 1, "") for i, view in enumerate(views)))
    # Existing justified rows can coexist with blank days. Geometry does not
    # depend on knowing a justification code or vocabulary.
    empty_region = (empty_punch_region(layout, views, structural, meta)
                    if not extraction_error and rows and not punches and not uncertain and not movement
                    else None)
    # Prose is a strong exclusion signal only with native text and no clock,
    # day, attendance or table evidence. OCR-only exclusions stay conservative.
    prose = native and prose_lines >= 5 and len(text.split()) >= 80 and not clock_signals
    verified_blank = bool((extraction_meta or {}).get('blank_verified') and not extraction_error and not text.strip() and not layout.get('words'))
    if verified_blank:
        relevance = 'non_attendance'
    elif extraction_error or not text.strip():
        relevance = "unknown"
    elif rows or punches or movement:
        relevance = "attendance"
    elif uncertain or geometry_issues:
        relevance = "unknown"
    elif exclusion:
        relevance = "non_attendance"
    elif (labels and any(label["kind"] == "summary" for label in labels)
          and not weekday_cells and not rows and not punches and not uncertain
          and not any(probable_daily_prefix(view.text) or explicit_signals(view, 1, "") for view in views)
          and sum(id(view) in summaries for view in views) >= max(2, len(views) // 2)):
        relevance = "non_attendance"
    elif (native and (admin or prose) and not attendance and not columns
          and not layout.get("tables") and not clock_signals and len(text.split()) >= 20
          and not any(probable_daily_prefix(view.text) for view in views)):
        relevance = "non_attendance"
    else:
        relevance = "unknown"
    return dict(relevance=relevance, rows=rows, punches=punches,
                **({"weekday_complete_grid": {"year": weekday_grid["year"], "month": weekday_grid["month"],
                    "rows": {views[i].line_id: value.isoformat() for i,value in weekday_grid["rows"].items()},
                    **({"interpretations": weekday_grid["interpretations"]} if weekday_grid.get("interpretations") else {}),
                    "pitch": weekday_grid["pitch"], "method": "complete_weekday_calendar_geometry"}} if weekday_grid else {}),
                **({"continuation_parents": continuation_parents} if continuation_parents else {}),
                uncertain=uncertain, attendance_tokens=attendance_tokens, geometry_issues=geometry_issues, labels=labels, columns=column_labels, headers=headers,
                inferred_tables=infer_punch_grid(headers, rows, layout.get("width")),
                signals={"administrative_terms": admin, "attendance_terms": attendance,
                         "prose_lines": prose_lines, "clock_signals": clock_signals,
                         "unclassified_clock_signals": unclassified_clock_signals,
                         "accounting_clock_signals": accounting_clock_signals,
                         "outside_daily_clock_signals": outside_daily_clock_signals,
                         "table_present": bool(layout.get("tables")), "native_text": native},
                classification_evidence={"non_attendance_family": "verified_blank" if verified_blank else family if exclusion else None,
                                         "empty_punch_region": empty_region},
                absence_rows=absence_rows,
                has_absence=bool(rows) and absence_rows == len(rows))

def validate_page(evidence, parsed_rows, events, legacy_decision, extraction_error=False, conflicts=()):
    geometry_issues = evidence.get("geometry_issues", ())
    parsed_ids = {row.line.line_id or row.line.line_no for row in parsed_rows}
    parsed_by_line = {}
    for row in parsed_rows:
        for event in getattr(row, "events", ()):
            source = getattr(event, "line", row.line)
            parsed_by_line.setdefault(source.line_id or source.line_no, []).append(event)
    for row in evidence["rows"]:
        row["status"] = ("matched" if (row["line_id"] or row.get("line_no")) in parsed_ids
                         else "unresolved")
    matched_rows = sum(row["status"] == "matched" for row in evidence["rows"])
    # Match each physical source anchor only once; equal times alone are not proof.
    candidates = evidence["punches"]
    used = set()
    # Index once by source line and decode references once per event. Keep
    # original event order within each line for the same one-to-one matching.
    events_by_line = {}
    for i, event in enumerate(events):
        ref = str(event.get("source_event_ref") or "")
        anchor = re.search(r":w(\d+)(?:-(\d+))?$", ref)
        column = None if anchor else re.search(r":col(\d+)$", ref)
        key = event.get("source_line_id") or event.get("source_line_no")
        events_by_line.setdefault(key, []).append((i, event, anchor, column))
    for candidate in candidates:
        candidate["status"] = "unresolved"
        anchor_events = [e for e in parsed_by_line.get(candidate["line_id"] or candidate.get("line_no"), [])
                         if candidate.get("word_index") is not None and e.source_word_start is not None and
                         e.source_word_start <= candidate["word_index"] <=
                         (e.source_word_end if e.source_word_end is not None else e.source_word_start)]
        word_index = candidate.get("word_index")
        conflict = any(item["line_id"] == candidate["line_id"] and
                       any(anchor and anchor[0] == "word" and word_index is not None
                           and anchor[1] <= word_index <= anchor[2]
                           for anchor in (c["anchor"] for c in item["candidates"]))
                       for item in conflicts)
        if extraction_error:
            candidate["reason"] = "document_extraction_error"
        elif conflict:
            candidate.update(status="conflict", reason="engine_conflict")
        elif not candidate.get("direction"):
            candidate["reason"] = "ambiguous_direction"
        elif (candidate["line_id"] or candidate.get("line_no")) not in parsed_ids:
            candidate["reason"] = "unrecognized_daily_row"
        elif anchor_events:
            candidate["reason"] = legacy_decision if legacy_decision.startswith("error_") else "event_rejected_before_output"
        else:
            candidate["reason"] = "incompatible_source_anchor"
        line_key = candidate["line_id"] or candidate.get("line_no")
        for i, event, anchor, column in events_by_line.get(line_key, ()):
            if i in used:
                continue
            if not anchor:
                if (column and candidate.get("char_start") == int(column[1])-1
                        and (candidate["line_id"] or candidate.get("line_no")) == (event.get("source_line_id") or event.get("source_line_no"))
                        and candidate["time"] == event.get("event_time_hhmm")
                        and candidate["direction"] == event.get("event_kind")):
                    used.add(i)
                    candidate.update(status="matched", reason=None, event_id=event.get("event_id"))
                    break
                continue
            if candidate.get("word_index") is None:
                continue
            start, end = int(anchor[1]), int(anchor[2] or anchor[1])
            same_anchor = ((candidate["line_id"] or candidate.get("line_no")) == (event.get("source_line_id") or event.get("source_line_no"))
                           and start <= candidate["word_index"] <= end)
            if same_anchor and candidate.get("direction") and (candidate["time"] != event.get("event_time_hhmm")
                                or candidate["direction"] != event.get("event_kind")):
                candidate["status"] = "conflict"
                candidate["reason"] = "time_or_direction_conflict"
            if same_anchor and candidate["time"] == event.get("event_time_hhmm") and candidate["direction"] in (None, event.get("event_kind")):
                used.add(i)
                candidate["status"] = "matched"
                candidate["reason"] = None
                candidate["event_id"] = event.get("event_id")
                candidate["resolved_direction"] = event.get("event_kind")
                break
    missing = sum(p["status"] != "matched" for p in candidates)
    direction_resolved = sum(bool(p.get("direction") or p.get("resolved_direction")) for p in candidates)
    dated = sum(bool(events[i].get("event_ts")) for i in used)
    reasons = []
    unresolved_rows = any(getattr(row, "events", ()) or getattr(row, "unresolved_reason", None)
                          for row in parsed_rows)
    empty_proven = evidence["has_absence"] or bool(
        evidence.get("classification_evidence", {}).get("empty_punch_region"))
    if extraction_error:
        state = "EXTRACTION_ERROR"
    elif legacy_decision == "error_parser_exception":
        state = "PARSER_ERROR"
    elif evidence.get("classification_evidence", {}).get("non_attendance_family") == "verified_blank" and not events and not candidates:
        state = "NON_ATTENDANCE"
    elif conflicts or any(p["status"] == "conflict" for p in candidates):
        state = "AMBIGUOUS"
        reasons.append("conflicting_source_event")
    elif legacy_decision.startswith("error"):
        state = "PARTIAL" if events else "UNRECOGNIZED"
        reasons.append(legacy_decision)
    elif (evidence["relevance"] == "non_attendance" and not events and not candidates
          and not evidence["uncertain"] and not evidence["rows"] and not parsed_rows):
        state = "NON_ATTENDANCE"
    elif missing or evidence["uncertain"] or geometry_issues or matched_rows < len(evidence["rows"]):
        state = "PARTIAL" if events else "UNRECOGNIZED"
    elif events and candidates and len(used) == len(events) and dated == len(events):
        state = "COMPLETE"
    elif (not events and not candidates and not conflicts and empty_proven
          and evidence["rows"] and matched_rows == len(evidence["rows"])
          and not unresolved_rows):
        state = "EMPTY_VALID"
    else:
        state = "PARTIAL" if events else "UNRECOGNIZED"
    if evidence.get("tilted_rows", {}).get("unresolved"):
        if state in {"COMPLETE", "EMPTY_VALID"}:
            state = "PARTIAL"
        reasons.append("missing_tilted_row_date")
    if evidence.get("weekday_complete_grid"):
        # Complete positional calendar proof establishes dates, not complete
        # recognition of printed clocks. The OCR may have omitted a whole cell.
        # Independent source review can close this page-level uncertainty.
        if state in {"COMPLETE", "EMPTY_VALID"}:
            state = "PARTIAL"
        reasons.append("weekday_grid_content_coverage_unverified")
    if state == "UNRECOGNIZED" and evidence["rows"] and not events and not candidates:
        if not empty_proven:
            reasons.append("absence_not_proven_for_all_daily_rows")
        elif unresolved_rows:
            reasons.append("unresolved_parser_rows")
    if dated < len(used):
        reasons.append("missing_event_timestamp")
    if missing:
        reasons.append("unmatched_punch_candidates")
    if evidence["uncertain"]:
        reasons.append("uncertain_clock_signals")
    if geometry_issues:
        reasons.append("ambiguous_punch_column_geometry")
    if matched_rows < len(evidence["rows"]):
        reasons.append("unmatched_daily_rows")
    # Keep validation deficits separate from punch candidates: a missing
    # independent match is not proof that the emitted event is incorrect.
    diagnostics = [
        {**row, "kind": "unmatched_daily_row", "reason": "unmatched_daily_rows",
         "category": "row_recognition"}
        for row in evidence["rows"] if row["status"] != "matched"
    ]
    diagnostics.extend({**issue, "category": "column_geometry"} for issue in geometry_issues)
    for i, event in enumerate(events):
        if i not in used or not event.get("event_ts"):
            reason = "unsupported_output_event" if i not in used else "missing_event_timestamp"
            diagnostics.append({
                "kind": "output_event_validation", "category": "validation_gap",
                "status": "unresolved", "reason": reason, "bbox": None,
                "event_id": event.get("event_id"), "source_event_ref": event.get("source_event_ref"),
                "line_id": event.get("source_line_id"), "line_no": event.get("source_line_no"),
                "text": event.get("event_raw"), "time": event.get("event_time_hhmm"),
                "direction": event.get("event_kind"), "event_ts": event.get("event_ts"),
            })
    if events and not candidates:
        reasons.append("no_independent_punch_candidates")
    if len(used) < len(events):
        reasons.append("unsupported_output_event")
    if any(not event.get("event_ts") for event in events) and "missing_event_timestamp" not in reasons:
        reasons.append("missing_event_timestamp")
    if state == "PARTIAL" and not reasons:
        reasons.append("insufficient_validation_evidence")
    evidence["validation"] = {
        "schema": "nursind.page_validation.v1",
        "metrics": {
            "daily_rows": {"matched": matched_rows, "total": len(evidence["rows"])},
            "punch_candidates": {"matched": len(used), "total": len(candidates)},
            "output_events": {"matched": len(used), "total": len(events)},
            "dated_events": {"matched": sum(bool(e.get("event_ts")) for e in events), "total": len(events)},
        },
        "issues": diagnostics,
    }
    def ratio(a, b):
        return round(a / b, 6) if b else None
    return dict(quality_state=state, attendance_relevance="attendance" if events else evidence["relevance"],
                review_required=state not in {"COMPLETE", "EMPTY_VALID", "NON_ATTENDANCE"},
                row_coverage=ratio(matched_rows, len(evidence["rows"])),
                punch_coverage=ratio(len(used), len(candidates)),
                event_support=ratio(len(used), len(events)),
                direction_coverage=ratio(direction_resolved, len(candidates) + len(evidence["uncertain"])),
                date_coverage=ratio(dated, len(candidates)),
                candidate_punches=len(candidates), unmatched_punches=missing,
                uncertain_signals=len(evidence["uncertain"]),
                quality_reasons=";".join(reasons))
