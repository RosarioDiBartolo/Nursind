from __future__ import annotations

import pandas as pd

from core.csv_validation import require_columns
from core.parsing import DOW_BY_WEEKDAY
from core.shift_logic import to_datetime_series


def normalize_employee(name: str | None) -> str:
    return " ".join((name or "").strip().lower().split()) or "unknown"


def _event_sort_key(df: pd.DataFrame) -> pd.DataFrame:
    working = df.copy()
    if "source_row_index" not in working.columns:
        if "source_line_no" in working.columns:
            working.loc[:, "source_row_index"] = working["source_line_no"]
        else:
            working.loc[:, "source_row_index"] = pd.NA
    if "event_index" not in working.columns:
        working.loc[:, "event_index"] = pd.NA
    working = working.assign(
        source_row_index=pd.to_numeric(working["source_row_index"], errors="coerce"),
        event_index=pd.to_numeric(working["event_index"], errors="coerce"),
    )
    return working


def normalize_events_file(
    df: pd.DataFrame,
    *,
    source_events_csv: str,
    file_id: str | None,
    file_name: str | None,
    source_employee: str | None,
) -> tuple[pd.DataFrame, dict[str, int]]:
    scoped_df = df
    if source_employee and "source_employee" in df.columns:
        employee_key = normalize_employee(source_employee)
        employee_series = df["source_employee"].fillna("").astype(str).map(normalize_employee)
        scoped_df = df.loc[employee_series == employee_key].copy()

    stats = {
        "events_rows_in": int(len(scoped_df)),
        "events_valid": 0,
        "events_invalid_kind": 0,
        "events_invalid_ts": 0,
    }
    if scoped_df.empty:
        return pd.DataFrame(), stats
    require_columns(
        scoped_df,
        ("event_kind", "event_ts"),
        source=source_events_csv,
        stage="pair_employee_events",
    )

    kind = scoped_df["event_kind"].fillna("").astype(str).str.strip().str.upper()
    ts = to_datetime_series(scoped_df["event_ts"])

    valid_kind = kind.isin(["E", "U"])
    valid_ts = ts.notna()
    valid_mask = valid_kind & valid_ts

    stats["events_valid"] = int(valid_mask.sum())
    stats["events_invalid_kind"] = int((~valid_kind).sum())
    stats["events_invalid_ts"] = int((valid_kind & ~valid_ts).sum())

    if not valid_mask.any():
        return pd.DataFrame(), stats

    working = scoped_df.loc[valid_mask].copy()
    working = working.assign(
        event_kind=kind.loc[valid_mask].astype("object"),
        event_ts=ts.loc[valid_mask],
    )

    if "event_raw" not in working.columns:
        working.loc[:, "event_raw"] = None
    if "source_row_index" not in working.columns:
        if "source_line_no" in working.columns:
            working.loc[:, "source_row_index"] = scoped_df.loc[valid_mask, "source_line_no"]
        else:
            working.loc[:, "source_row_index"] = pd.NA
    if "event_index" not in working.columns:
        working.loc[:, "event_index"] = pd.NA
    for target, source, fallback in (
        ("file_id", "source_file_id", file_id),
        ("file_name", "source_file_name", file_name),
    ):
        if source in working.columns:
            working = working.assign(**{target: working[source].fillna(fallback if fallback is not None else "")})
        elif fallback is not None or target not in working.columns:
            working = working.assign(**{target: fallback})

    working.loc[:, "source_events_csv"] = source_events_csv
    return _event_sort_key(working), stats


def events_to_partial_pairs(events_df: pd.DataFrame) -> pd.DataFrame:
    if events_df.empty:
        return pd.DataFrame(
            columns=[
                "year",
                "month",
                "day",
                "dow",
                "entry_ts",
                "exit_ts",
                "duration_hhmm",
                "turno",
                "entry_raw",
                "exit_raw",
                "file_id",
                "file_name",
                "source_csv",
            ]
        )

    events = events_df.loc[events_df["event_kind"].isin(["E", "U"])].sort_values(
        by=["event_ts", "source_events_csv", "source_row_index", "event_index", "event_kind"],
        kind="stable",
    )
    ts = events["event_ts"]
    entry = events["event_kind"].eq("E")
    raw = events.get("event_raw", pd.Series(None, index=events.index, dtype=object))
    refs = events.get("source_event_ref", pd.Series("", index=events.index, dtype=object))
    columns = {
        "year": ts.dt.year,
        "month": ts.dt.month,
        "day": ts.dt.day,
        "dow": ts.dt.dayofweek.map(dict(enumerate(DOW_BY_WEEKDAY))),
        "entry_ts": ts.where(entry),
        "exit_ts": ts.where(~entry),
        "duration_hhmm": None,
        "turno": None,
        "entry_raw": raw.where(entry, None),
        "exit_raw": raw.where(~entry, None),
        "file_id": events["file_id"],
        "file_name": events["file_name"],
        "source_csv": events["source_events_csv"],
        "entry_event_ref": refs.where(entry),
        "exit_event_ref": refs.where(~entry),
    }
    for column in ("parser_id", "source_doc_json", "source_page_no", "source_line_id"):
        if column in events:
            columns[column] = events[column]
    return pd.DataFrame(columns, index=events.index).reset_index(drop=True)


def dedupe_events(events_df: pd.DataFrame) -> tuple[pd.DataFrame, int]:
    if events_df.empty:
        return events_df, 0
    working = events_df.copy()
    # Called on one employee history; raw OCR spelling is not punch identity.
    # Keep one representative for counting, without modifying documentary CSVs.
    working.loc[:, "_event_minute"] = working["event_ts"].dt.floor("min")
    before = len(working)
    # Prefer an occurrence backed by a complete source row. In particular,
    # the monthly-row pairing guard must not lose a pair merely because its
    # entry also occurs in an incomplete duplicate document.
    row_columns = ["source_doc_json", "source_page_no", "source_line_id"]
    working["_complete_row"] = False
    if all(column in working.columns for column in row_columns):
        identity = ["source_events_csv", *(["file_id"] if "file_id" in working.columns else []), *row_columns]
        known = working[row_columns].notna().all(axis=1) & working[row_columns].astype(str).ne("").all(axis=1)
        rows = working.loc[known]
        complete = rows.groupby(identity, dropna=False)["event_kind"].transform("nunique").eq(2)
        working.loc[known, "_complete_row"] = complete
    working = working.sort_values(
        by=[
            "_complete_row",
            "event_ts",
            "event_kind",
            "source_events_csv",
            *(["file_id"] if "file_id" in working.columns else []),
            "source_row_index",
            "event_index",
        ],
        ascending=[False, *([True] * (6 if "file_id" in working.columns else 5))],
        kind="stable",
    )
    working = working.drop_duplicates(
        subset=["event_kind", "_event_minute"],
        keep="first",
    )
    deduped = before - len(working)
    working = working.sort_values(["event_ts", "event_kind"], kind="stable")
    return working.drop(columns=["_event_minute", "_complete_row"]).reset_index(drop=True), int(deduped)


__all__ = [
    "dedupe_events",
    "events_to_partial_pairs",
    "normalize_employee",
    "normalize_events_file",
]

