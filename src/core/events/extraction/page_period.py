"""Resolve the attendance period independently of the chosen punch strategy."""

from pathlib import Path

from core.parsing import (
    infer_year_month_from_filename,
    infer_year_month_from_header,
    infer_year_month_from_header_date,
    infer_year_month_from_text,
    normalize_text,
)

from core.events.extraction.monthly_header import monthly_title_year_month
from core.events.extraction.attendance_period import recover_attendance_period
from core.events.extraction.workflow_header import workflow_year_month, is_workflow_monthly

def resolve_page_year_month(
    *,
    page_text: str,
    source_path: Path,
) -> tuple[int | None, int | None, str]:
    if "situazione mensile presenze" in normalize_text(page_text):
        year, month = monthly_title_year_month(page_text)
        return year, month, "monthly_title" if year is not None else "monthly_missing_title"

    year, month = workflow_year_month(page_text)
    if year is not None and month is not None:
        return year, month, "workflow_header"
    if is_workflow_monthly(page_text):
        return None, None, "workflow_missing_header"

    header = page_text.splitlines()[:12]
    if any("ricon" in line.lower() or "data turno ent-1" in line.lower() for line in header):
        titles = [line for line in header if "mese" in line.lower()]
        year, month = infer_year_month_from_text("\n".join(titles))
        return year, month, "attendance_title" if year else "none"

    year, month = infer_year_month_from_text(page_text)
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


def period_for_rows(page_texts, page_no, rows, base_period):
    year, month, source = base_period
    if source in {"workflow_missing_header", "monthly_missing_title"}:
        return base_period
    if year and source not in {"header_date", "filename"}:
        return base_period
    recovered = recover_attendance_period(page_texts, page_no, rows)
    if recovered:
        return recovered
    # Print dates and filenames cannot independently date a daily punch.
    return None, None, "none"
