"""Join a printed monthly summary to its immediately preceding title."""

import re
from core.parsing import normalize_text
from .calendar_segments import segment, assess
from .parsers.common import iter_preferred_lines
from .parsers.explicit_punches import explicit_signals
from .parsers.printed_day_lanes import bordered_days
from .parsers.structural_rows import daily_table_header, summary_line
from .continuation_slots import verify_positions
from .models import ParsedRow
from .saved_frame import valid_frame


def _lines(layout):
    return list(iter_preferred_lines({"layout": {"pages": [layout]}}))


def _conflict(left, right):
    for old in left["headers"][0]:
        for new in right["headers"][0]:
            if (
                abs(
                    old["box"][0] / left["frame"]["width"] - new["box"][0] / right["frame"]["width"]
                )
                < 0.015
                and old["raw"][0].upper() != new["raw"][0].upper()
            ):
                return True
    return False


def continuation(layouts, number, text, context, document, rows, period, evidence):
    if "totali mensili" not in normalize_text(text) or not number:
        return None
    target = layouts.get(number)
    previous = layouts.get(number - 1)
    if not target or "elenco timbrature" in normalize_text(text):
        return None
    if not valid_frame(target) or not all(w.get("line_id") for w in target["words"]):
        return None
    lines = _lines(target)
    current = segment(target, lines)
    if not current["headers"] or not current["rows"] or current["rows"][0]["day"] <= 1:
        return None
    evidence["adjacent_period"] = dict(
        current=current["layout"], reasons=["previous_title_unverified"]
    )
    if (
        not previous
        or not valid_frame(previous)
        or not all(w.get("line_id") for w in previous["words"])
    ):
        return None
    prior = segment(previous, _lines(previous))
    if not any(w["kind"] == "title" for w in prior["periods"]):
        return None
    digest = document.get("extraction", {}).get("source_sha256")
    source = document.get("source") or {}
    person = all(
        str(context.get("source_" + k) or "").strip()
        and source.get(k, context["source_" + k]) == context["source_" + k]
        for k in ("employee", "employee_id")
    )
    relation = assess(
        prior,
        current,
        same_pdf=bool(re.fullmatch("[0-9a-f]{64}", digest or "")),
        same_person=person and prior["identity_header"],
        existing=period,
    )
    reasons = relation["reasons"]
    proof = evidence["adjacent_period"] = dict(
        previous=prior["layout"],
        current=current["layout"],
        previous_page=number - 1,
        bounds=relation["bounds"],
        printed=relation["printed"],
        reasons=reasons,
        witnesses=[
            [
                dict(kind=w["kind"], indices=[w[k]["index"] for k in ("month", "year") if k in w])
                for w in part["periods"]
            ]
            for part in (prior, current)
        ],
    )
    if sum(w["kind"] == "title" for w in prior["periods"]) != 1:
        reasons.append("ambiguous_title")
    if any(
        len({r["number"]["line"] for r in part["rows"]}) != len(part["rows"])
        or any(
            a["number"]["box"][1] >= b["number"]["box"][1]
            for a, b in zip(part["rows"], part["rows"][1:])
        )
        for part in (prior, current)
    ):
        reasons.append("row_order_conflict")
    if not reasons and _conflict(prior, current):
        reasons.append("conflicting_columns")
    if len(prior["rows"]) < 3 or len(current["rows"]) < 2:
        reasons.append("insufficient_rows")
    if not all(source.get(k) for k in ("employee", "employee_id")) and not all(
        str(n) in context.get("prior_periods", {}) for n in (number - 1, number)
    ):
        reasons.append("missing_replay_context")
    # Historical periods can veto a join, never supply a missing date.
    for n in (number - 1, number):
        saved = context.get("prior_periods", {}).get(str(n))
        if saved and tuple(saved) != relation["printed"]:
            reasons.append("prior_period_conflict")
    if reasons:
        return None
    anchors = {r["number"]["line"]: (r["day"], r["dow"]) for r in current["rows"]}
    if any(row.printed_date or anchors.get(row.line.line_id) != (row.day, row.dow) for row in rows):
        reasons.append("unverified_daily_row")
        return None
    proposed = list(rows)
    if not proposed:
        days = bordered_days(lines, relation["printed"], daily_table_header, summary_line)
        for i, (day, dow) in days.items():
            line = lines[i]
            if anchors.get(line.line_id) == (day, dow):
                proposed.append(ParsedRow(day, dow, line, tuple(explicit_signals(line, day, dow))))
    if not proposed:
        reasons.append("no_bound_rows")
        return None
    proof["positions"] = [verify_positions(row, current["headers"][0]) for row in proposed]
    if None in proof["positions"]:
        reasons.append("unverified_direction")
        return None
    rows[:] = proposed
    proof["days"] = [r["number"]["index"] for r in current["rows"]]
    return relation["printed"]
