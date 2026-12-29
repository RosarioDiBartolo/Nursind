"""Literal witnesses for an adjacent pair of monthly tables."""

import calendar
from datetime import date
import re

from core.parsing import MONTH_WORDS, calendar_dow, normalize_text, to_dow
from core.pipeline.fingerprints import fingerprint

MONTHS = {k: v for k, v in MONTH_WORDS.items() if len(k) > 4}


def _anchor(word):
    return dict(
        line=word["line_id"],
        index=word["word_index"],
        raw=word["text"],
        box=[word[k] for k in ("x0", "y0", "x1", "y1")],
        confidence=word.get("confidence"),
    )


def _periods(lines):
    for i, line in enumerate(lines):
        text = normalize_text(line.text)
        if "totali mensili nel mese di" in text:
            kind = "summary"
        elif "elenco timbrature" in text:
            kind = "title"
        else:
            continue
        months = [w for w in line.words if normalize_text(w["text"]) in MONTHS]
        if not months:
            yield dict(kind=kind, period=None)
        for month in months:
            years = [
                w
                for row in lines[i : i + 3]
                for w in row.words
                if re.fullmatch(r"20[0-9]{2}", w["text"])
                and (
                    abs(w["x0"] - month["x0"]) <= 65
                    or (
                        w["y0"] > month["y0"] + 5
                        and any(
                            normalize_text(t["text"]) == "totali" and abs(w["x0"] - t["x0"]) <= 10
                            for t in line.words
                        )
                    )
                )
                and abs(w["y0"] - month["y0"]) <= 28
            ]
            if len(months) != 1 or len(years) != 1:
                yield dict(kind=kind, period=None, month=_anchor(month))
                continue
            year = years[0]
            yield dict(
                kind=kind,
                period=(int(year["text"]), MONTHS[normalize_text(month["text"])]),
                month=_anchor(month),
                year=_anchor(year),
            )


def segment(layout, lines):
    rows, headers = [], []
    for line in lines:
        words = line.words
        labels = [w for w in words if re.fullmatch("Ent|Usc|Use", w["text"], re.I)]
        if len(labels) >= 4:
            headers.append([_anchor(w) for w in labels])
        if "totali mensili" in normalize_text(line.text):
            break
        offset = int(bool(words) and words[0]["text"] in ("|", "I", "i"))
        if len(words) < offset + 2:
            continue
        number, weekday = words[offset : offset + 2]
        if (
            re.fullmatch("[0-9]{1,2}", number["text"])
            and number["x0"] < layout["width"] * 0.2
            and re.fullmatch(
                r"(?:lune|marte|mercole|giove|vener)di|sabato|domenica",
                normalize_text(weekday["text"]),
            )
        ):
            rows.append(
                dict(
                    day=int(number["text"]),
                    dow=to_dow(weekday["text"]),
                    number=_anchor(number),
                    weekday=_anchor(weekday),
                )
            )
    return dict(
        layout=fingerprint(layout),
        page=layout["page_no"],
        rows=rows,
        headers=headers,
        periods=list(_periods(lines)),
        frame={k: layout.get(k) for k in ("width", "height", "rotation_ccw")},
        units="pt",
        transform=None,
        identity_header=any(re.search(r"\bmatricola\b", l.text, re.I) for l in lines),
    )


def same_table(left, right):
    if any(len(s["headers"]) != 1 for s in (left, right)):
        return False
    a, b = left["headers"][0], right["headers"][0]

    # Compare ordered column labels in page fractions, never transfer boxes.
    def positions(s, header):
        return [(w["raw"][0].upper(), w["box"][0] / s["frame"]["width"]) for w in header]

    for header in (a, b):
        if any(u["box"][0] >= v["box"][0] for u, v in zip(header, header[1:])):
            return False
    matches = [
        (x, y)
        for u, x in positions(left, a)
        for v, y in positions(right, b)
        if u == v and abs(x - y) < 0.015
    ]
    return (
        len(matches) >= 4
        and len(set(x for x, _ in matches)) == len(matches)
        and all(y < z for (_, y), (_, z) in zip(matches, matches[1:]))
    )


def assess(left, right, *, same_pdf, same_person, existing):
    """Report independent blockers. Only directly observed bounds can be linked."""
    reasons = []
    if not same_pdf or right["page"] != left["page"] + 1:
        reasons.append("not_contiguous")
    if not same_person or right["identity_header"]:
        reasons.append("identity_unverified")
    if not same_table(left, right):
        reasons.append("table_unverified")
    witnesses = left["periods"] + right["periods"]
    values = {w["period"] for w in witnesses if w["period"]}
    if any(not w["period"] for w in witnesses):
        reasons.append("incomplete_period_witness")
    period = next(iter(values)) if len(values) == 1 else None
    if (
        not period
        or not any(w["kind"] == "title" and w["period"] for w in left["periods"])
        or not any(w["kind"] == "summary" and w["period"] for w in right["periods"])
    ):
        reasons.append("printed_period_unresolved")
    if period and existing and period != existing:
        reasons.append("existing_period_conflict")
    a, b = left["rows"], right["rows"]
    if not a or not b or a[-1]["day"] + 1 != b[0]["day"]:
        reasons.append("boundary_unverified")
    if period:
        for side, rows in (("previous", a), ("current", b)):
            days = [r["day"] for r in rows]
            if days != sorted(set(days)) or any(
                not 1 <= r["day"] <= calendar.monthrange(*period)[1]
                or calendar_dow(date(*period, r["day"])) != r["dow"]
                for r in rows
            ):
                reasons.append(side + "_calendar_conflict")
        if not b or b[-1]["day"] != calendar.monthrange(*period)[1]:
            reasons.append("end_unverified")
    if a and a[0]["day"] != 1:
        reasons.append("start_unverified")
    return dict(
        printed=period,
        reasons=reasons,
        bounds=[[r[0]["day"], r[-1]["day"]] if r else None for r in (a, b)],
    )
