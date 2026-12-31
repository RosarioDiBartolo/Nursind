from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

from core.parsing import (
    calendar_dow,
    infer_year_month_from_filename,
    infer_year_month_from_header,
    infer_year_month_from_header_date,
    infer_year_month_from_text,
    normalize_text,
    numeric_month_header,
)

from core.events.extraction.monthly_header import monthly_title_year_month
from core.events.extraction.attendance_period import recover_attendance_period, reconsider_attendance_period
from core.events.extraction.workflow_header import workflow_year_month, is_workflow_monthly

from core.pipeline.fingerprints import fingerprint

from .adjacent_period import continuation
from .structural_orientation import orientation, tilted_rows
from .bologna_layout import decode_bologna_layout
from .models import ParsedEvent, ParsedRow
from .page_evidence import analyze_page, validate_page
from .date_evidence import locate_dates
from .parsers import load_parsers
from .parser_comparison import choose_page_parser
from .page_checkpoint import PageCheckpoint
from .parsers.common import document_text, get_layout_pages
from .parsers.delimited_punches import MARKER
from .parsers.explicit_punches import EXTRA_O_NORMALIZATION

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
        key = (page_no, row.line.line_id or row.line.line_no, row.day, row.dow, row.printed_date)
        if key in seen:
            continue
        seen.add(key)
        deduped.append(row)
    deduped.sort(
        key=lambda item: (normalize_page_no(item.line.page_no),
                          0 if item.printed_date or item.unresolved_reason else item.day,
                          item.line.line_no)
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


def resolve_page_year_month(
    *,
    page_text: str,
    source_path: Path,
    parser_id: str | None = None,
) -> tuple[int | None, int | None, str]:
    if "situazione mensile presenze" in normalize_text(page_text):
        year, month = monthly_title_year_month(page_text)
        return year, month, "monthly_title" if year is not None else "monthly_missing_title"

    year, month = workflow_year_month(page_text)
    if year is not None and month is not None:
        return year, month, "workflow_header"
    if is_workflow_monthly(page_text):
        return None, None, "workflow_missing_header"

    year, month = infer_year_month_from_text(page_text)
    numeric = numeric_month_header(page_text, printed=(year, month))
    if numeric is not None and (not numeric[0] or (year and (year, month) != numeric)):
        return None, None, "numeric_header_conflict"
    if year is not None and month is not None:
        return year, month, "text"

    year, month = infer_year_month_from_header(page_text)
    if year is not None and month is not None:
        return year, month, "header"

    year, month = infer_year_month_from_filename(source_path)
    if year is not None and month is not None:
        return year, month, "filename"

    year, month = infer_year_month_from_header_date(page_text)
    if year is not None and month is not None:
        return year, month, "header_date"

    return None, None, "none"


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
        "source_event_ref": _event_ref(
            source_doc_json=source_context["source_doc_json"],
            page_no=page_no,
            line_id=event.line.line_id,
            line_no=line_no,
            word_start=event.source_word_start,
            word_end=event.source_word_end,
            slot=event.source_slot,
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


def parse_document_pages(
    *,
    document: dict[str, Any],
    source_context: dict[str, Any],
    source_path: Path,
    max_unmatched_examples_per_file: int,
    checkpoint_dir: Path | None = None,
    retained_pages: dict[int, dict[str, Any]] | None = None,
    approved_replay=None,
) -> tuple[
    dict[str, Any],
    list[dict[str, Any]],
    list[dict[str, Any]],
    list[dict[str, Any]],
    list[dict[str, Any]],
]:
    result = base_process_result(source_context)
    event_rows: list[dict[str, Any]] = []
    page_rows: list[dict[str, Any]] = []
    pages_missing_year_month: list[dict[str, Any]] = []
    low_coverage_pages: list[dict[str, Any]] = []

    document = decode_bologna_layout(document)
    checkpoint = PageCheckpoint(None if approved_replay is not None else checkpoint_dir, document, source_context, source_path,
                                max_unmatched_examples_per_file)
    # No whole-document parser output is retained: final page checkpoints are
    # consulted before running the engines.
    primary_parser = load_parsers()[0]
    primary_error = None
    rows_by_page = {}
    page_texts = resolve_page_texts(document)
    layouts = {normalize_page_no(p.get("page_no")): p for p in get_layout_pages(document)}
    extraction_metadata = {normalize_page_no(p.get("page_no")): p
                           for p in document.get("extraction", {}).get("pages", [])}
    extraction_errors = {
        int(item["page_no"]): str(item["error"])
        for item in document.get("extraction", {}).get("page_errors", [])
    }
    page_numbers = resolve_page_numbers(
        document=document,
        page_texts=page_texts,
        rows_by_page=rows_by_page,
    )

    retained_pages = retained_pages or {}
    if not set(retained_pages).issubset(page_numbers) or set(retained_pages).intersection(extraction_errors):
        raise ValueError("Retained pages no longer match the source document")
    if approved_replay is not None:
        approved_replay.bind(document, source_context, page_numbers, retained_pages)

    rows_without_events_examples: list[str] = []
    rows_considered_total = 0
    rows_with_events_total = 0
    rows_without_events_total = 0
    events_extracted_total = 0
    events_dropped_missing_year_month_total = 0
    pages_relevant_total = 0
    pages_skipped_non_event_total = 0
    pages_error_total = 0

    for page_no in page_numbers:
        counters_before = (rows_considered_total, rows_with_events_total, rows_without_events_total,
                           events_extracted_total, events_dropped_missing_year_month_total,
                           pages_relevant_total, pages_skipped_non_event_total, pages_error_total)
        cached = retained_pages.get(page_no)
        if cached is None:
            cached = checkpoint.load(page_no)
        if cached is not None:
            event_rows.extend(cached['events'])
            page_rows.append(cached['page'])
            pages_missing_year_month.extend(cached['missing'])
            low_coverage_pages.extend(cached['low'])
            rows_without_events_examples.extend(cached['examples'][:max(0, max_unmatched_examples_per_file - len(rows_without_events_examples))])
            (rows_considered_total, rows_with_events_total, rows_without_events_total,
             events_extracted_total, events_dropped_missing_year_month_total,
             pages_relevant_total, pages_skipped_non_event_total, pages_error_total) = (
                a + b for a, b in zip(counters_before, cached['counters']))
            continue
        missing_start, low_start, examples_start = (len(pages_missing_year_month), len(low_coverage_pages), len(rows_without_events_examples))
        parser = primary_parser
        event_start = len(event_rows)
        page_rows_input = rows_by_page.get(page_no, [])
        rows_considered = len(page_rows_input)
        page_text = page_texts.get(page_no, "")
        if not page_text and page_rows_input:
            page_text = "\n".join(row.line.text for row in page_rows_input if row.line.text)
        if not page_text and page_no == 1 and not extraction_metadata.get(page_no, {}).get("blank_verified"):
            page_text = document_text(document)

        page_parser_error = None
        evidence = analyze_page(layouts.get(page_no, {}), page_text, page_no in extraction_errors,
                                extraction_metadata.get(page_no))
        if page_no not in extraction_errors:
            comparison_engine = approved_replay.choose if approved_replay is not None else choose_page_parser
            parser, page_rows_input, comparison = comparison_engine(
                document, layouts.get(page_no), page_text, page_no, primary_parser,
                [], None)
            page_rows_input = list(dedupe_rows(tuple(page_rows_input)))
            rows_considered = len(page_rows_input)
            evidence["parser_comparison"] = comparison
            failures = [f"{d['parser_id']}: {d['error']}" for d in comparison["candidates"] if d["error"]]
            if failures:
                page_parser_error = "; ".join(failures)
        else:
            comparison = {"disagreement": False}

        page_year, page_month, year_month_source = resolve_page_year_month(
            page_text=page_text,
            source_path=source_path,
            parser_id=parser.parser_id,
        )
        page_kind = classify_page_kind(page_text=page_text, rows_considered=rows_considered)
        if year_month_source == "header_date":
            # A print date is not an attendance period.
            page_year, page_month, year_month_source = None, None, "none"
        weekday_grid = evidence.get("weekday_complete_grid")
        period_conflict = year_month_source == "numeric_header_conflict"
        if period_conflict:
            # Do not replace incompatible printed titles with a weaker fallback.
            weekday_grid = None
        elif weekday_grid:
            page_year, page_month, year_month_source = weekday_grid["year"], weekday_grid["month"], "weekday_complete_grid"
        elif page_year is None and page_rows_input:
            recovered = recover_attendance_period(page_texts, page_no, page_rows_input)
            if recovered:
                page_year, page_month, year_month_source = recovered
        elif page_rows_input:
            recovered = reconsider_attendance_period(page_texts, page_no, page_rows_input,
                                                    (page_year, page_month))
            if recovered:
                page_year, page_month, year_month_source = recovered

        if page_no not in extraction_errors and approved_replay is None:
            frame = orientation(layouts.get(page_no, {}))
            if frame:
                evidence["structural_orientation"] = frame
            if page_no - 1 not in extraction_errors and not weekday_grid and not period_conflict:
                printed = continuation(
                    layouts, page_no, page_text, source_context,
                    document, page_rows_input,
                    (page_year, page_month) if page_year and year_month_source != "filename" else None,
                    evidence,
                )
                if printed:
                    page_year, page_month = printed
                    year_month_source = "adjacent_printed_summary"
                    rows_considered = len(page_rows_input)
                    page_kind = classify_page_kind(page_text=page_text, rows_considered=rows_considered)
                elif "adjacent_period" in evidence and year_month_source == "filename":
                    page_year, page_month, year_month_source = None, None, "none"

        source_ordinals = {}
        if (approved_replay is None and year_month_source == "text" and not page_parser_error
                and not comparison.get("disagreement") and not evidence.get("continuation_parents")
                and page_no not in extraction_errors):
            fit = tilted_rows(layouts.get(page_no), page_rows_input, page_year, page_month)
            if fit:
                page_rows_input, source_ordinals, evidence["tilted_rows"] = fit
                rows_considered = len(page_rows_input)

        evidence["row_dates"] = []
        evidence["layout_revision"] = fingerprint(layouts[page_no]) if page_no in layouts else None
        evidence["event_row_links"] = {}
        evidence["source_digest"] = document.get("extraction", {}).get("source_sha256")
        rows_with_events = 0
        dated_periods = {(row.printed_date.year, row.printed_date.month)
                         for row in page_rows_input if row.printed_date}
        if dated_periods and not any(row.events and not row.printed_date for row in page_rows_input):
            page_year, page_month = next(iter(dated_periods)) if len(dated_periods) == 1 else (None, None)
            year_month_source = "movement_dates"
        rows_without_events = 0
        events_extracted = 0
        candidate_events = 0
        invalid_events = 0
        undated_events = []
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

                row_day = parsed_row.printed_date or (
                    _build_day(year=page_year, month=page_month, day_value=parsed_row.day)
                    if page_year is not None and page_month is not None else None
                )
                reliable_dow = parsed_row.dow or None
                valid_weekday = not (row_day is not None and reliable_dow
                                     and calendar_dow(row_day) != reliable_dow)
                row_line = {"line_id": parsed_row.line.line_id, "line_no": parsed_row.line.line_no}
                continuation_parent = evidence.get("continuation_parents", {}).get(
                    parsed_row.line.line_id or parsed_row.line.line_no)
                if not continuation_parent:
                    evidence["row_dates"].append({
                        **row_line, "day": parsed_row.day, "dow": parsed_row.dow,
                        "date": row_day.isoformat() if row_day else None,
                        "weekday_mismatch": not valid_weekday,
                        **({"date_evidence_method": "complete_weekday_calendar_geometry"} if weekday_grid and
                            weekday_grid["rows"].get(parsed_row.line.line_id) == (row_day.isoformat() if row_day else None) else {}),
                    })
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
                if not parsed_row.printed_date and not has_page_year_month:
                    undated_events.extend(
                        {"line_id": parsed_row.line.line_id, "line_no": parsed_row.line.line_no,
                         "day": parsed_row.day, "kind": event.event_kind, "time": event.event_time_hhmm}
                        for event in row_events
                    )
                if not valid_weekday:
                    date_mismatches += len(row_events)
                if (parsed_row.printed_date or has_page_year_month) and valid_weekday:
                    # Allocate new marker reads after the existing event ordinals
                    # so accepted edits keep pointing at their original entities.
                    legacy_index = 0
                    marker_index = sum(e.normalization_kind not in (MARKER, EXTRA_O_NORMALIZATION)
                                       for e in row_events)
                    extra_o_index = sum(e.normalization_kind != EXTRA_O_NORMALIZATION for e in row_events)
                    for event in row_events:
                        if event.normalization_kind == EXTRA_O_NORMALIZATION:
                            event_index = extra_o_index
                            extra_o_index += 1
                        elif event.normalization_kind == MARKER:
                            event_index = marker_index
                            marker_index += 1
                        else:
                            event_index = legacy_index
                            legacy_index += 1
                        resolved_year = parsed_row.printed_date.year if parsed_row.printed_date else page_year
                        resolved_month = parsed_row.printed_date.month if parsed_row.printed_date else page_month
                        if resolved_year is None or resolved_month is None:
                            continue
                        if parsed_row.printed_date and event.day != parsed_row.printed_date.day:
                            invalid_events += 1
                            continue
                        if (event.line.line_id, event.source_word_start, event.day, event.event_kind, event.event_time_hhmm) in comparison.get('conflicts', []):
                            invalid_events += 1
                            continue
                        event_row = build_event_row(
                            source_context=source_context,
                            parser_id=(event.event_pattern.split(":", 1)[0]
                                       if event.event_pattern.split(":", 1)[0] in
                                       {"explicit_punches", "column_punches", "movement_list"}
                                       else parser.parser_id),
                            page_no=page_no,
                            page_year=resolved_year,
                            page_month=resolved_month,
                            event_index=source_ordinals.get((event.line.line_id, event.source_word_start),
                                                            event_index),
                            event=event,
                        )
                        if (event_row is None or event.event_kind not in {"E", "U"}
                                or event.day != parsed_row.day
                                or (event.source_word_start is None and event.match_start is None)
                                or (event.source_word_start is not None and not (
                                    0 <= event.source_word_start <= (event.source_word_end if event.source_word_end is not None else event.source_word_start) < len(event.line.words)))
                                or (event.source_word_start is None and not (
                                    0 <= event.match_start < (event.match_end or 0) <= len(event.line.text)))):
                            invalid_events += 1
                            continue
                        emitted_for_row += 1
                        event_rows.append(event_row)
                        evidence["event_row_links"][event_row["event_id"]] = continuation_parent or row_line
                        events_extracted += 1

                if emitted_for_row > 0:
                    rows_with_events += 1
                else:
                    rows_without_events += 1

            if undated_events:
                decision = "error_missing_year_month"
                decision_reason = "missing_page_year_month"
                relevant_for_coverage = True
                pages_relevant_total += 1
                pages_error_total += 1
                events_dropped_missing_year_month = len(undated_events)
                events_dropped_missing_year_month_total += events_dropped_missing_year_month
                pages_missing_year_month.append(
                    {
                        "source_doc_json": source_context["source_doc_json"],
                        "source_file_name": source_context.get("source_file_name"),
                        "source_file_id": source_context.get("source_file_id"),
                        "source_drive_path": source_context.get("source_drive_path"),
                        "source_file_link": source_context.get("source_file_link"),
                        "page_no": page_no,
                        "rows_considered": rows_considered,
                        "candidate_events": len(undated_events),
                        "undated_events": undated_events,
                        "header_preview": header_preview(page_text) if page_text else None,
                    }
                )
            else:
                decision = "parsed"
                decision_reason = "parsed"
                relevant_for_coverage = bool(page_kind == "events_table")
                if relevant_for_coverage:
                    pages_relevant_total += 1

        if invalid_events and not str(decision).startswith("error_"):
            decision = "error_invalid_event"
            decision_reason = f"{invalid_events} events rejected: invalid date or time"
            pages_error_total += 1

        if date_mismatches and not str(decision).startswith('error_'):
            decision = "error_day_weekday_mismatch"
            decision_reason = f"{date_mismatches} events rejected: day/weekday mismatch"
            pages_error_total += 1

        unresolved = [f"{row.line.line_id}: {row.unresolved_reason}" for row in page_rows_input
                      if row.unresolved_reason]
        if unresolved:
            # Keep usable events, but never advertise a partial movement page as complete.
            pages_error_total += int(not str(decision).startswith("error_"))
            if not str(decision).startswith("error_"):
                decision = "error_unresolved_movements"
                decision_reason = "unresolved_movements"

        if decision == "skipped_non_event":
            pages_skipped_non_event_total += 1

        if relevant_for_coverage:
            rows_considered_total += rows_considered
            rows_with_events_total += rows_with_events
            rows_without_events_total += rows_without_events

        events_extracted_total += events_extracted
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

        evidence["page_date"], evidence["row_date_evidence"] = locate_dates(
            layouts.get(page_no, {}), page_year, page_month, year_month_source,
            evidence["row_dates"], continuation=evidence.get("adjacent_period"),
        )
        evidence["parser_trace"] = [
            {"kind": "parsed_event", "line_id": event.line.line_id, "text": event.event_raw,
             "time": event.event_time_hhmm, "direction": event.event_kind,
             "day": event.day, "strategy": event.event_pattern, "source_origin": event.source_origin,
             "slot": event.source_slot, "bbox": (
                 [event.source_bbox_x0, event.source_bbox_y0, event.source_bbox_x1, event.source_bbox_y1]
                 if all(v is not None for v in (event.source_bbox_x0, event.source_bbox_y0,
                                                event.source_bbox_x1, event.source_bbox_y1)) else None)}
            for row in page_rows_input for event in row.events]
        evidence["parser_id"] = parser.parser_id
        if page_parser_error:
            if decision == "skipped_non_event":
                pages_skipped_non_event_total -= 1
            if not str(decision).startswith("error_"):
                pages_error_total += 1
            decision = "error_parser_exception"
            decision_reason = page_parser_error
            unresolved.append(page_parser_error)
        quality = validate_page(evidence, page_rows_input, event_rows[event_start:],
                                decision, page_no in extraction_errors, comparison.get("anchor_conflicts", ()))
        if comparison['disagreement'] and quality['quality_state'] not in {'EXTRACTION_ERROR', 'PARSER_ERROR'}:
            quality['quality_state'] = 'AMBIGUOUS'
            quality['review_required'] = True
            quality['quality_reasons'] = ';'.join(filter(None, [quality['quality_reasons'], 'parser_disagreement']))
        classification = evidence.get("classification_evidence", {})
        if quality["quality_state"] == "NON_ATTENDANCE" and classification.get("non_attendance_family"):
            decision_reason = classification["non_attendance_family"]
        elif quality["quality_state"] == "EMPTY_VALID" and classification.get("empty_punch_region"):
            decision_reason = classification["empty_punch_region"]["method"]
        if decision == "skipped_non_event" and evidence["relevance"] == "attendance":
            decision = "error_unrecognized_page"
            decision_reason = "attendance_evidence_without_parsed_rows"
            relevant_for_coverage = True
            pages_skipped_non_event_total -= 1
            pages_relevant_total += 1
            pages_error_total += 1
        page_rows.append(
            {
                "page_ref": f"{source_context['source_doc_json']}#p{page_no}",
                "source_doc_json": source_context["source_doc_json"],
                "source_file_id": source_context.get("source_file_id"),
                "source_file_name": source_context.get("source_file_name"),
                "source_employee": source_context.get("source_employee"),
                "source_employee_id": source_context.get("source_employee_id"),
                "source_drive_path": source_context.get("source_drive_path"),
                "source_file_link": source_context.get("source_file_link"),
                "page_no": page_no,
                "page_kind": page_kind,
                "decision": decision,
                "decision_reason": decision_reason,
                "parser_id": parser.parser_id,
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
                **quality,
                "_evidence": evidence,
            }
        )

        counters_after = (rows_considered_total, rows_with_events_total, rows_without_events_total,
                          events_extracted_total, events_dropped_missing_year_month_total,
                          pages_relevant_total, pages_skipped_non_event_total, pages_error_total)
        checkpoint.save(page_no, {'events': event_rows[event_start:], 'page': page_rows[-1],
                                  'missing': pages_missing_year_month[missing_start:],
                                  'low': low_coverage_pages[low_start:], 'examples': rows_without_events_examples[examples_start:],
                                  'counters': [b-a for a,b in zip(counters_before, counters_after)]})

    extraction_errors = {
        int(item["page_no"]): str(item["error"])
        for item in document.get("extraction", {}).get("page_errors", [])
    }
    for page in page_rows:
        if page["page_no"] in extraction_errors:
            pages_error_total += int(not str(page["decision"]).startswith("error_"))
            page.update(decision="error_extraction",
                        decision_reason=extraction_errors[page["page_no"]],
                        parse_error=extraction_errors[page["page_no"]])
    result['pages_retained'] = len(retained_pages)
    result['pages_reparsed'] = len(page_numbers) - len(retained_pages) - checkpoint.reused
    result['pages_checkpoint_reused'] = checkpoint.reused
    result['parser_checkpoints_reused'] = checkpoint.parser_reused
    result["extraction_completeness"] = "partial" if extraction_errors else "complete"
    result["primary_parser_error"] = primary_error
    result["review_pages"] = sum(bool(page["review_required"]) for page in page_rows)
    result["document_non_attendance"] = bool(page_rows) and all(page["quality_state"] == "NON_ATTENDANCE" for page in page_rows)
    result["status"] = "ok"
    result["error"] = None
    result["error_code"] = None
    # A mixed document reports its most frequent engine; event-level provenance
    # remains authoritative and page diagnostics retain the other engines.
    engine_counts = defaultdict(int)
    for event in event_rows:
        engine_counts[event["parser_id"]] += 1
    document_engine = max(engine_counts, key=lambda key: (engine_counts[key], key)) if engine_counts else primary_parser.parser_id
    result["doc_format"] = document_engine
    result["parser_id"] = document_engine
    result["rows_considered"] = rows_considered_total
    result["rows_with_events"] = rows_with_events_total
    result["rows_without_events"] = rows_without_events_total
    result["events_extracted"] = events_extracted_total
    result["events_dropped_missing_year_month"] = events_dropped_missing_year_month_total
    result["pages_total"] = len(page_numbers)
    result["pages_relevant"] = pages_relevant_total
    result["pages_skipped_non_event"] = pages_skipped_non_event_total
    result["pages_error"] = pages_error_total
    result["rows_without_events_examples"] = rows_without_events_examples
    if rows_considered_total > 0:
        result["coverage_ratio"] = round(rows_with_events_total / rows_considered_total, 6)
    else:
        result["coverage_ratio"] = None
    result["header_preview"] = header_preview(document_text(document))
    if approved_replay is not None:
        approved_replay.finish()
    return result, event_rows, page_rows, pages_missing_year_month, low_coverage_pages


__all__ = [
    "base_process_result",
    "parse_document_pages",
]
