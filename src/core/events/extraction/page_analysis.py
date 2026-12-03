from __future__ import annotations

from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

from core.parsing import calendar_dow, normalize_text
from core.events.extraction.page_period import period_for_rows, resolve_page_year_month

from .bologna_layout import decode_bologna_layout
from .models import DocumentPage, ParsedEvent, ParsedRow
from .parsers import resolve_parser
from .parsers.common import document_text, get_layout_pages
from .page_router import route_page
from .identity import employee_identity
from .table_evidence import unrecognized_table

LOW_COVERAGE_RATIO = 0.6


def header_preview(text: str, *, max_lines: int = 3, max_chars: int = 240) -> str:
    lines: list[str] = []
    for raw in text.splitlines():
        clean = raw.strip()
        if not clean:
            continue
        lines.append(clean)
        if len(lines) >= max_lines:
            break
    preview = " | ".join(lines)
    if len(preview) > max_chars:
        return f"{preview[:max_chars].rstrip()}..."
    return preview


def normalize_page_no(value: object) -> int:
    try:
        parsed = int(str(value or "").strip())
    except Exception:
        return 1
    return parsed if parsed > 0 else 1


def _parse_hhmm(time_str: str) -> tuple[int, int, int] | None:
    try:
        hour_s, minute_s = time_str.split(":")
        hour = int(hour_s)
        minute = int(minute_s)
    except Exception:
        return None
    if hour == 24 and minute == 0:
        return 1, 0, 0
    if 0 <= hour <= 23 and 0 <= minute <= 59:
        return 0, hour, minute
    return None


def _to_dt(base_day: date, time_str: str) -> datetime | None:
    parsed = _parse_hhmm(time_str)
    if parsed is None:
        return None
    day_offset, hour, minute = parsed
    dt = datetime(base_day.year, base_day.month, base_day.day, hour, minute)
    if day_offset:
        dt = dt + timedelta(days=day_offset)
    return dt


def _build_day(*, year: int, month: int, day_value: int) -> date | None:
    try:
        return date(year, month, day_value)
    except Exception:
        return None


def _event_ref(
    *,
    source_doc_json: str,
    page_no: int,
    line_id: str | None,
    line_no: int,
    word_start: int | None,
    word_end: int | None,
    slot: str | None,
    col_start: int | None,
) -> str:
    anchor: list[str] = [f"p{page_no}"]
    if line_id:
        anchor.append(f"line={line_id}")
    else:
        anchor.append(f"line_no={line_no}")
    if word_start is not None:
        if word_end is None or word_end == word_start:
            anchor.append(f"w{word_start}")
        else:
            anchor.append(f"w{word_start}-{word_end}")
    elif slot:
        anchor.append(f"slot={slot}")
    elif col_start is not None:
        anchor.append(f"col={col_start}")
    return f"{source_doc_json}#{':'.join(anchor)}"


def dedupe_rows(rows: tuple[ParsedRow, ...]) -> tuple[ParsedRow, ...]:
    deduped: list[ParsedRow] = []
    seen: set[tuple] = set()
    for row in rows:
        page_no = normalize_page_no(row.line.page_no)
        key = (page_no, row.day, row.dow, row.line.text)
        if row.printed_date or row.unresolved_reason:
            key += (row.printed_date, row.line.line_no)
        if key in seen:
            continue
        seen.add(key)
        deduped.append(row)
    deduped.sort(
        key=lambda item: (
            normalize_page_no(item.line.page_no),
            0 if item.printed_date or item.unresolved_reason else item.day,
            item.line.line_no,
        )
    )
    return tuple(deduped)


def resolve_page_texts(document: dict[str, Any]) -> dict[int, str]:
    page_texts: dict[int, str] = {}
    for page in get_layout_pages(document):
        page_no = normalize_page_no(page.get("page_no"))
        raw_lines = page.get("lines")
        if not isinstance(raw_lines, list):
            continue
        lines: list[str] = []
        for raw_line in raw_lines:
            if not isinstance(raw_line, dict):
                continue
            line_text = str(raw_line.get("text") or "").strip("\r\n")
            if line_text:
                lines.append(line_text)
        if lines:
            page_texts[page_no] = "\n".join(lines)

    if not page_texts:
        full_text = document_text(document)
        if full_text:
            page_texts[1] = full_text
    return page_texts


def resolve_page_numbers(
    *,
    document: dict[str, Any],
    page_texts: dict[int, str],
    rows_by_page: dict[int, list[ParsedRow]],
) -> list[int]:
    page_numbers: set[int] = set(page_texts.keys())

    document_payload = document.get("document")
    if isinstance(document_payload, dict):
        try:
            page_count = int(str(document_payload.get("page_count") or "").strip())
        except Exception:
            page_count = 0
        if page_count > 0:
            page_numbers.update(range(1, page_count + 1))

    page_numbers.update(rows_by_page.keys())
    if not page_numbers:
        return [1]
    return sorted(page_numbers)


def classify_page_kind(*, page_text: str, rows_considered: int) -> str:
    if rows_considered > 0:
        return "events_table"

    norm = normalize_text(page_text)
    if not norm:
        return "unknown"
    if any(token in norm for token in ("totali", "riepilogo", "saldo", "indennita")):
        return "summary"
    if any(token in norm for token in ("matricola", "ente", "stabil", "qualifica")):
        return "cover"
    if any(token in norm for token in ("elaborazione", "pag.", "data e ora stampa")):
        return "metadata"
    return "unknown"


def build_event_row(
    *,
    source_context: dict[str, Any],
    parser_id: str,
    page_no: int,
    page_year: int,
    page_month: int,
    event_index: int,
    event: ParsedEvent,
) -> dict[str, Any] | None:
    day_value = _build_day(year=page_year, month=page_month, day_value=event.day)
    if day_value is None:
        return None
    day_value += timedelta(days=event.day_offset)
    event_dt = _to_dt(day_value, event.event_time_hhmm)
    if event_dt is None:
        return None

    match_col_start: int | None = None
    if event.match_start is not None:
        match_col_start = event.match_start + 1

    normalized_slot = event.source_slot if event.source_slot else "unknown"
    line_no = int(event.line.line_no)
    event_id = f"{source_context['source_doc_json']}#p{page_no}:l{line_no}:i{event_index}"
    return {
        "event_id": event_id,
        "event_ts": event_dt.strftime("%Y-%m-%d %H:%M:%S"),
        "dow": calendar_dow(event_dt),
        "event_kind": str(event.event_kind).strip().upper(),
        "event_time_hhmm": event.event_time_hhmm,
        "event_raw": event.event_raw,
        "parser_id": parser_id,
        "source_origin": event.source_origin,
        "source_doc_json": source_context["source_doc_json"],
        "source_file_id": source_context.get("source_file_id"),
        "source_file_name": source_context.get("source_file_name"),
        "source_employee": source_context.get("source_employee"),
        "source_drive_path": source_context.get("source_drive_path"),
        "source_file_link": source_context.get("source_file_link"),
        "source_page_no": page_no,
        "source_line_id": event.line.line_id,
        "source_line_no": line_no,
        "source_slot": normalized_slot,
        "source_word_start": event.source_word_start,
        "source_word_end": event.source_word_end,
        "source_date_word_index": event.date_word_index,
        "source_direction_word_index": event.direction_word_index,
        "source_bbox_x0": event.source_bbox_x0,
        "source_bbox_y0": event.source_bbox_y0,
        "source_bbox_x1": event.source_bbox_x1,
        "source_bbox_y1": event.source_bbox_y1,
        "source_event_ref": _event_ref(
            source_doc_json=source_context["source_doc_json"],
            page_no=page_no,
            line_id=event.line.line_id,
            line_no=line_no,
            word_start=event.source_word_start,
            word_end=event.source_word_end,
            slot=normalized_slot,
            col_start=match_col_start,
        ),
    }


def base_process_result(
    source_context: dict[str, Any],
    *,
    error: str | None = None,
) -> dict[str, Any]:
    return {
        "status": "error",
        "source_doc_json": source_context["source_doc_json"],
        "source_file_ref": source_context.get("source_file_ref"),
        "source_file_id": source_context.get("source_file_id"),
        "source_file_name": source_context.get("source_file_name"),
        "source_drive_path": source_context.get("source_drive_path"),
        "source_file_link": source_context.get("source_file_link"),
        "output_events_csv": None,
        "output_pages_csv": None,
        "doc_format": None,
        "parser_id": None,
        "rows_considered": 0,
        "rows_with_events": 0,
        "rows_without_events": 0,
        "events_extracted": 0,
        "events_dropped_missing_year_month": 0,
        "pages_total": 0,
        "pages_relevant": 0,
        "pages_skipped_non_event": 0,
        "pages_error": 0,
        "coverage_ratio": None,
        "rows_without_events_examples": [],
        "error_code": None if error is None else "processing_error",
        "error": error,
        "header_preview": None,
    }


def _consistent_day(row, year, month):
    day = row.printed_date or (
        _build_day(year=year, month=month, day_value=row.day) if year and month else None
    )
    if not day:
        return False
    prefix = row.line.text.split(maxsplit=2)
    if row.dow == "MA" and len(prefix) >= 2 and prefix[1] == "M":
        return calendar_dow(day) in {"MA", "ME"}
    return not row.dow or calendar_dow(day) == row.dow


def _parse_page(
    page_no,
    page_texts,
    layouts,
    source_context,
    source_path,
    max_unmatched_examples_per_file,
    preferred,
):
    event_rows: list[dict[str, Any]] = []
    pages_missing_year_month: list[dict[str, Any]] = []
    low_coverage_pages: list[dict[str, Any]] = []

    rows_without_events_examples = []
    page_text = page_texts.get(page_no, "")
    local = DocumentPage(page_no, page_text, layouts.get(page_no)).parser_input()
    identity = employee_identity(page_text)
    if identity["employee"] and not source_context.get("source_employee"):
        source_context = {**source_context, "source_employee": identity["employee"]}

    base_period = resolve_page_year_month(page_text=page_text, source_path=source_path)

    def period_for(rows):
        return period_for_rows(page_texts, page_no, rows, base_period)

    def inconsistent(rows):
        year, month, _ = period_for(rows)
        return sum(
            len(row.events)
            for row in rows
            if row.events and not _consistent_day(row, year, month)
        )

    routed = route_page(local, page_text, preferred, inconsistent)
    parser = routed.parser
    page_rows_input = dedupe_rows(routed.rows)
    rows_considered = len(page_rows_input)

    page_year, page_month, year_month_source = period_for(page_rows_input)
    page_kind = classify_page_kind(page_text=page_text, rows_considered=rows_considered)

    rows_with_events = 0
    dated_periods = {
        (row.printed_date.year, row.printed_date.month)
        for row in page_rows_input
        if row.printed_date
    }
    if dated_periods:
        page_year, page_month = (
            next(iter(dated_periods)) if len(dated_periods) == 1 else (None, None)
        )
        year_month_source = "movement_dates"
    rows_without_events = 0
    events_extracted = 0
    candidate_events = 0
    date_mismatches = 0
    events_dropped_missing_year_month = 0

    if rows_considered <= 0:
        decision = "skipped_non_event"
        decision_reason = "no_parsed_rows"
        relevant_for_coverage = False
    else:
        has_page_year_month = page_year is not None and page_month is not None
        for parsed_row in page_rows_input:
            row_events = list(parsed_row.events)
            candidate_events += len(row_events)

            if not row_events:
                rows_without_events += 1
                line_example = parsed_row.line.text.strip()
                if (
                    line_example
                    and len(rows_without_events_examples) < max_unmatched_examples_per_file
                ):
                    rows_without_events_examples.append(line_example)
                continue

            emitted_for_row = 0
            valid_weekday = not (parsed_row.printed_date or has_page_year_month) or _consistent_day(
                parsed_row, page_year, page_month
            )
            if not valid_weekday:
                date_mismatches += len(row_events)
            if (parsed_row.printed_date or has_page_year_month) and valid_weekday:
                for event_index, event in enumerate(row_events):
                    resolved_year = (
                        parsed_row.printed_date.year if parsed_row.printed_date else page_year
                    )
                    resolved_month = (
                        parsed_row.printed_date.month if parsed_row.printed_date else page_month
                    )
                    if resolved_year is None or resolved_month is None:
                        continue
                    event_row = build_event_row(
                        source_context=source_context,
                        parser_id=parser.parser_id,
                        page_no=page_no,
                        page_year=resolved_year,
                        page_month=resolved_month,
                        event_index=event_index,
                        event=event,
                    )
                    if event_row is None:
                        continue
                    emitted_for_row += 1
                    event_rows.append(event_row)
                    events_extracted += 1

            if emitted_for_row > 0:
                rows_with_events += 1
            else:
                rows_without_events += 1

        if candidate_events > 0 and not dated_periods and (page_year is None or page_month is None):
            decision = "error_missing_year_month"
            decision_reason = "missing_page_year_month"
            relevant_for_coverage = True
            events_dropped_missing_year_month = candidate_events
            pages_missing_year_month.append(
                {
                    "source_doc_json": source_context["source_doc_json"],
                    "source_file_name": source_context.get("source_file_name"),
                    "source_file_id": source_context.get("source_file_id"),
                    "source_drive_path": source_context.get("source_drive_path"),
                    "source_file_link": source_context.get("source_file_link"),
                    "page_no": page_no,
                    "rows_considered": rows_considered,
                    "candidate_events": candidate_events,
                    "undated_events": [
                        {
                            "line_id": row.line.line_id,
                            "line_no": row.line.line_no,
                            "day": row.day,
                            "kind": event.event_kind,
                            "time": event.event_time_hhmm,
                        }
                        for row in page_rows_input
                        for event in row.events
                    ],
                    "header_preview": header_preview(page_text) if page_text else None,
                }
            )
            if events_extracted > 0:
                event_rows = [
                    row for row in event_rows if int(row.get("source_page_no") or -1) != page_no
                ]
                events_extracted = 0
            rows_with_events = 0
            rows_without_events = rows_considered
        else:
            decision = "parsed"
            decision_reason = "parsed"
            relevant_for_coverage = bool(page_kind == "events_table")

    if date_mismatches:
        decision = "error_day_weekday_mismatch"
        decision_reason = f"{date_mismatches} events rejected: day/weekday mismatch"

    unresolved = [
        f"{row.line.line_id}: {row.unresolved_reason}"
        for row in page_rows_input
        if row.unresolved_reason
    ]
    if unresolved or routed.unresolved:
        relevant_for_coverage = True
        # Keep usable events, but never advertise a partial movement page as complete.
        if not str(decision).startswith("error_"):
            decision = "error_unresolved_movements"
            decision_reason = "unresolved_movements"

    if not str(decision).startswith("error_") and unrecognized_table(
        page_text, recognized_lines={row.line.text for row in page_rows_input}
    ):
        relevant_for_coverage = True
        page_kind = "events_table"
        decision = "error_unrecognized_rows"
        decision_reason = "dated_attendance_rows_unrecognized"

    if routed.conflict or routed.missing_evidence or routed.cell_missing:
        if not decision.startswith("error_"):
            relevant_for_coverage = True
            decision = "error_conflicting_results" if routed.conflict else "error_unrecognized_rows"
            decision_reason = (
                "competing_assignments" if routed.conflict else "unmatched_printed_punches"
            )

    if decision == "skipped_non_event" and page_kind == "unknown" and page_text.strip():
        decision = "error_unrecognized_layout"
        decision_reason = "insufficient_evidence_to_exclude"
        relevant_for_coverage = True

    coverage_ratio_page = None
    if relevant_for_coverage and rows_considered > 0:
        coverage_ratio_page = round(rows_with_events / rows_considered, 6)
        if coverage_ratio_page < LOW_COVERAGE_RATIO:
            low_coverage_pages.append(
                {
                    "source_doc_json": source_context["source_doc_json"],
                    "source_file_name": source_context.get("source_file_name"),
                    "source_file_id": source_context.get("source_file_id"),
                    "source_drive_path": source_context.get("source_drive_path"),
                    "source_file_link": source_context.get("source_file_link"),
                    "page_no": page_no,
                    "coverage_ratio_page": coverage_ratio_page,
                    "rows_considered": rows_considered,
                    "rows_without_events": rows_without_events,
                    "events_extracted": events_extracted,
                }
            )

    if decision == "error_missing_year_month":
        state = "missing_period"
    elif routed.conflict:
        state = "conflicting_results"
    elif decision.startswith("error_"):
        state = "parsed_partial" if events_extracted else "unrecognized_layout"
    elif events_extracted and not (identity["employee"] or source_context.get("source_employee")):
        state = "missing_identity"
    elif events_extracted:
        state = "parsed_complete" if routed.validated else "parsed_partial"
    else:
        state = "no_events"

    page = {
        "page_ref": f"{source_context['source_doc_json']}#p{page_no}",
        "source_doc_json": source_context["source_doc_json"],
        "source_file_id": source_context.get("source_file_id"),
        "source_file_name": source_context.get("source_file_name"),
        "source_employee": source_context.get("source_employee"),
        "source_drive_path": source_context.get("source_drive_path"),
        "source_file_link": source_context.get("source_file_link"),
        "page_no": page_no,
        "page_kind": page_kind,
        "page_status": state,
        "page_employee": identity["employee"],
        "page_identity_status": identity["identity_status"],
        "page_employee_identifier": identity["employee_identifier"],
        "strategy_validated": routed.validated,
        "strategy_attempts": ",".join(routed.attempts),
        "explicit_candidates": routed.candidates,
        "explicit_unmatched": routed.missing_evidence,
        "clock_cells": routed.cell_candidates,
        "clock_cells_unmatched": routed.cell_missing,
        "decision": decision,
        "decision_reason": decision_reason,
        "parser_id": "unsupported"
        if decision == "error_unrecognized_rows" and not events_extracted
        else parser.parser_id,
        "page_year": page_year,
        "page_month": page_month,
        "year_month_source": year_month_source,
        "relevant_for_coverage": relevant_for_coverage,
        "rows_considered": rows_considered,
        "rows_with_events": rows_with_events,
        "rows_without_events": rows_without_events,
        "events_extracted": events_extracted,
        "events_dropped_missing_year_month": events_dropped_missing_year_month,
        "coverage_ratio_page": coverage_ratio_page,
        "header_preview": header_preview(page_text) if page_text else None,
        "parse_error": " | ".join(unresolved) or None,
    }

    return (
        page,
        event_rows,
        pages_missing_year_month,
        low_coverage_pages,
        rows_without_events_examples,
    )


def parse_document_pages(
    *,
    document: dict[str, Any],
    source_context: dict[str, Any],
    source_path: Path,
    max_unmatched_examples_per_file: int,
    checkpoint=None,
) -> tuple[
    dict[str, Any],
    list[dict[str, Any]],
    list[dict[str, Any]],
    list[dict[str, Any]],
    list[dict[str, Any]],
]:
    document = decode_bologna_layout(document)
    texts = resolve_page_texts(document)
    layouts = {normalize_page_no(p.get("page_no")): p for p in get_layout_pages(document)}
    numbers = resolve_page_numbers(document=document, page_texts=texts, rows_by_page={})
    errors = {
        int(item["page_no"]): str(item["error"])
        for item in document.get("extraction", {}).get("page_errors", [])
    }
    result = base_process_result(source_context)
    pages, events, missing, low, examples = [], [], [], [], []
    for number in numbers:
        context = [
            source_context,
            str(source_path),
            max_unmatched_examples_per_file,
            errors.get(number),
            texts.get(number - 1),
            texts.get(number),
            texts.get(number + 1),
        ]
        key = checkpoint.key(layouts.get(number), context) if checkpoint else None
        ref = f"{source_context['source_doc_json']}#p{number}"
        outcome = checkpoint.load(ref, key) if checkpoint else None
        if outcome is None:
            preferred = (
                checkpoint.preferred(layouts.get(number), texts.get(number, ""))
                if checkpoint
                else None
            )
            outcome = _parse_page(
                number,
                texts,
                layouts,
                source_context,
                source_path,
                max_unmatched_examples_per_file,
                preferred,
            )
            if number in errors:
                outcome[0].update(
                    page_status="extraction_error",
                    decision="error_extraction",
                    decision_reason=errors[number],
                    parse_error=errors[number],
                    relevant_for_coverage=True,
                )
            if checkpoint:
                checkpoint.save(ref, key, outcome, layouts.get(number), texts.get(number, ""))
        page, page_events, missing_pages, low_pages, unmatched = outcome
        pages.append(page)
        events.extend(page_events)
        missing.extend(missing_pages)
        low.extend(low_pages)
        examples.extend(unmatched[: max(0, max_unmatched_examples_per_file - len(examples))])
    relevant = [page for page in pages if page["relevant_for_coverage"]]
    for field in (
        "rows_considered",
        "rows_with_events",
        "rows_without_events",
        "events_extracted",
        "events_dropped_missing_year_month",
    ):
        result[field] = sum(page[field] for page in relevant)
    parser_ids = {page["parser_id"] for page in relevant}
    parser = resolve_parser(document)
    result.update(
        status="ok",
        parser_id=next(iter(parser_ids))
        if len(parser_ids) == 1
        else "mixed"
        if parser_ids
        else parser.parser_id,
        doc_format=parser.legacy_doc_format,
        pages_total=len(pages),
        pages_relevant=len(relevant),
        pages_skipped_non_event=sum(page["decision"] == "skipped_non_event" for page in pages),
        pages_error=sum(page["decision"].startswith("error_") for page in pages),
        extraction_completeness="partial" if errors else "complete",
        rows_without_events_examples=examples,
        header_preview=header_preview(document_text(document)),
    )
    if result["rows_considered"]:
        result["coverage_ratio"] = round(result["rows_with_events"] / result["rows_considered"], 6)
    return result, events, pages, missing, low
