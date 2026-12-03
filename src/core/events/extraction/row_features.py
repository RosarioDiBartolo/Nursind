"""Reusable day and labelled-column recognition, independent of the employer."""

from dataclasses import dataclass
from datetime import datetime
import re

from core.parsing import calendar_dow, parse_day_header


def printed_date(token):
    if not re.fullmatch(r"\d{1,2}/\d{1,2}/(?:\d{2}|\d{4})", token):
        return None
    pattern = "%d/%m/%Y" if len(token.rsplit("/", 1)[1]) == 4 else "%d/%m/%y"
    try:
        return datetime.strptime(token, pattern).date()
    except ValueError:
        return None


def row_date(line):
    prefix = re.split(r"[\s;|]+", line.text.strip(" \t|;"), maxsplit=2)
    for token in prefix[:2]:
        value = printed_date(token.strip("|;"))
        if value:
            return value.day, calendar_dow(value), value
    header = parse_day_header(line.text)
    return (*header, None) if header else None


def printed_range(text):
    pairs = set(
        re.findall(
            r"\bdal\s+(\d\d/\d\d/\d{4})\s+al\s+(\d\d/\d\d/\d{4})\b",
            "\n".join(text.splitlines()[:20]),
            re.I,
        )
    )
    if len(pairs) == 1:
        start, end = map(printed_date, pairs.pop())
        if start and end and start <= end:
            return start, end
    return None


@dataclass(frozen=True)
class Column:
    kind: str
    position: float
    tolerance: float


_LABEL = re.compile(r"(?:entrata|ingresso|ent|uscita|usc|[eu])(?:[-_]?\d+)?", re.I)


def labelled_columns(line):
    labels = []
    for word in line.words:
        label = word["text"].rstrip(":")
        if _LABEL.fullmatch(label):
            labels.append((label, (word["x0"] + word["x1"]) / 2))
    kinds = ["U" if label.lower().startswith("u") else "E" for label, _ in labels]
    if set(kinds) != {"E", "U"} or any(a[1] >= b[1] for a, b in zip(labels, labels[1:])):
        return ()
    return tuple(
        Column(kind, x, min(abs(x - y) for _, y in labels if y != x) * 0.43)
        for kind, (_, x) in zip(kinds, labels)
    )
