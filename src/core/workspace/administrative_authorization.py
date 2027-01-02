"""Verify a printed authorization sheet, or just the header of a disjoint witness."""
from dataclasses import dataclass
from datetime import datetime
import re
from typing import NamedTuple

from core.events.extraction.saved_frame import valid_frame
from core.pipeline.fingerprints import fingerprint


_MONTHS = "GENNAIO FEBBRAIO MARZO APRILE MAGGIO GIUGNO LUGLIO AGOSTO SETTEMBRE OTTOBRE NOVEMBRE DICEMBRE".split()
_Y = (7, 22, 40, 58, 77, 92, 112, 148)
_FORBIDDEN = re.compile(r"TIMBR|INGRES|ENTRATA|USCITA|TRANSIT|ORAR|PUNZON")


class _Word(NamedTuple):
    text: str
    left: int
    right: int
    y: int


@dataclass(frozen=True)
class Authorization:
    period: str
    badge: str
    printed: int
    heading: str
    footer: str | None
    fields: tuple[tuple[int, str], ...]
    balances: tuple[str, ...] = ()


def _check(ok, reason):
    if not ok:
        raise ValueError(reason)


def _rows(layout, header_only, balances=False, quantities=False):
    _check(valid_frame(layout) and not layout.get("rotation_ccw")
           and not layout.get("ocr_deskew_degrees") and layout.get("method") != "ocr", "layout")
    words = layout["words"]
    _check({w["word_index"] for w in words} == set(range(len(words)))
           and all(w.get("confidence") is None for w in words), "word_binding")
    sx, sy = 1000 / layout["width"], 1000 / layout["height"]
    groups = []
    for w in sorted(words, key=lambda a: a["y0"] + a["y1"]):
        y = round((w["y0"] + w["y1"]) * sy / 2)
        if not groups or y - groups[-1][0] > 3:
            if header_only and len(groups) == 5:
                break
            groups.append((y, []))
        groups[-1][1].append((y, w))
    if quantities:
        # A partial control supports two rows only, never the intervening fields or the sheet.
        _check(len(groups) in (12, 13), "quantity_reference")
        groups = groups[:5] + groups[-5:-3]
    rows = []
    for i, (_, group) in enumerate(groups, 1):
        rows.append([])
        width, height = {2: (11.13, 13.10), 3: (9.07, 10.68)}.get(i, (8.10, 9.54))
        for y, w in group:
            text = w["text"].upper()
            _check(text and text == text.strip() and len(text) == len(w["text"])
                   and abs((w["x1"] - w["x0"]) * sx / len(text) - width) < .04
                   and abs((w["y1"] - w["y0"]) * sy - height) < .05, "word_geometry")
            rows[-1].append(_Word(text, round(w["x0"] * sx), round(w["x1"] * sx), y))
    for row in rows:
        row.sort(key=lambda t: t.left)
        _check(len({w.y for w in row}) == 1
               and all(a.right <= b.left for a, b in zip(row, row[1:])), "line_geometry")
    sequence = tuple(row[0].y for row in rows)
    allowed = (_Y, tuple(y + 1 for y in _Y), (7, 22, 40, 59, 78, 93, 113, 148))
    if quantities:
        allowed = (_Y[:5] + (119, 133), _Y[:5] + (133, 148))
    elif balances:
        count = len(rows) - 8
        _check(count in (1, 2, 3), "balance_count")
        footer = tuple(y + 14 * (count - 1) for y in (107, 127, 162))
        expected = _Y[:5] + (91, 105, 119)[:count] + footer
        allowed = (expected, tuple(y + 1 for y in expected))
    _check(sequence in [s[:5] if header_only else s for s in allowed], "row_count_or_position")
    return rows


def _line(words):
    return " ".join(w.text for w in words)


def _positions(row, lefts):
    _check(len(row) == len(lefts) and all(abs(w.left - x) <= 1 for w, x in zip(row, lefts)),
           "column_position")


def _period(stamp, institution, title, physical):
    _check(re.fullmatch(r"STAMPA DEL [0-9]{2}/[0-9]{2}/[0-9]{4} [0-9]{2}\.[0-9]{2}\.[0-9]{2} [1-9][0-9]?",
                        _line(stamp)), "stamp")
    _positions(stamp, (12, 68, 100, 189, 978 if len(stamp[-1].text) == 1 else 970))
    number = int(stamp[-1].text)
    _check(abs(stamp[-1].right - 986) <= 1 and type(physical) is int
           and physical >= 2 and number in (2, physical), "printed_page")
    _positions(institution, (428, 472, 506))
    _check(_line(institution) == "ASP DI RAGUSA" and len(title) == 6
           and _line(title[:4]) == "RILEVAZIONE DEL MESE DI"
           and abs(title[0].left + title[-1].right - 1000) <= 2
           and all(b.left - a.right in (9, 10) for a, b in zip(title, title[1:]))
           and title[-2].text in _MONTHS and re.fullmatch("[0-9]{4}", title[-1].text), "title")
    try:
        printed = datetime.strptime(_line(stamp[2:4]), "%d/%m/%Y %H.%M.%S")
        month = datetime(int(title[-1].text), _MONTHS.index(title[-2].text) + 1, 1)
    except ValueError:
        raise ValueError("invalid_date") from None
    _check(month <= printed, "print_order")
    return month.strftime("%Y-%m"), number


def _fields(identity, role):
    _positions(identity[:3], (22, 86, 140))
    _check(re.fullmatch(r"BADGE: [0-9]{3,5} COGNOME:", _line(identity[:3])), "badge")
    labels = [w for w in identity + role if w.text.endswith(":")]
    _positions(labels, (22, 140, 393, 602, 180, 393, 602))
    _check(re.fullmatch(r"BADGE: COGNOME: NOME: Q[A-Z]F: R\.: SEDE: U\.O:", _line(labels))
           and role[0].text == "TIPO" and abs(role[0].left - 140) <= 1, "field_labels")
    zones = [[w for w in row if a < w.left < b] for row in (identity, role)
             for a, b in ((210, 390), (440, 596), (639, 900))]
    _check(sum(map(len, zones)) + 9 == len(identity) + len(role), "stray_field")
    special = []
    for i, zone in enumerate(zones):
        _check(zone and abs(zone[0].left - (226, 447, 646)[i % 3]) <= 1
               and all(re.fullmatch(r"[A-ZÀ-Ü'().\[\]/0-9-]+", w.text)
                       and w.text != "U" and not _FORBIDDEN.search(w.text) for w in zone), "field")
        markers = [j for j, w in enumerate(zone) if w.text == "E"]
        digits = sum(c.isdigit() for w in zone for c in w.text)
        if markers or digits:
            _check(i >= 4 and len(markers) + digits == 1
                   and (not markers or i == 5 and 0 < markers[0] < len(zone) - 1), "field_signal")
            special.append((i - 4, fingerprint([(w.left, w.right, w.text) for w in zone])))
    return fingerprint(identity[1].text), fingerprint(_line(labels)), tuple(special)


def _footer(liquidate, offset, note):
    _positions(liquidate, (22, 94, 264, 296, 417, 433, 513))
    _positions(offset, (22, 264, 296, 417, 433, 521))
    _positions(note, (376, 489, 530))
    _check(re.fullmatch(r"[A-Z.]{8} _{20} PER AUTORIZZAZIONE A LIQUIDARE _{6}", _line(liquidate))
           and re.fullmatch(r"[A-Z.]{9}_{20} PER AUTORIZZAZIONE A COMPENSARE _{5}", _line(offset))
           and _line(note) == "AVVERTENZE: VEDI RETRO", "authorization")
    return fingerprint([_line(liquidate), _line(offset), _line(note)])


def _totals(row, *, durations):
    """Validate all six cells, including the zero columns and the split balance."""
    cells = [w.text for w in row[-6:]]
    _check([w.left for w in row[-6:]] == [385, 495, 592, 686, 796, 917], "balance_positions")
    if durations:
        _check(all(re.fullmatch(r"[0-9]{2}\.[0-5][0-9]", t) for t in cells), "duration")
        values = [60 * int(t[:2]) + int(t[3:]) for t in cells]
        evidence = values[4] % 60 + values[5] % 60 >= 60
    else:
        _check(all(re.fullmatch(r"0|[1-9][0-9]{0,2}", t) for t in cells), "quantity")
        values = list(map(int, cells))
        evidence = any(v >= 100 and v % 100 > 59 for v in values)
    _check(values[0] == values[1] == values[3] == 0 and values[2] == values[4] + values[5]
           and values[2] > 0, "balance_sum")
    return values, evidence


def _balances(rows, mode):
    """An integer witness and a carry witness provide different tests of the same role."""
    first = rows[-1]
    _positions(first[:-6], (22, 78, 98, 155, 211, 227, 283))
    label = _line(first[:-6])
    _check(re.fullmatch(r"[A-Z]{3}[0-9]{2} \( [A-Z]{6} [A-Z]{6} [A-Z] \([A-Z]{4}\. [0-9]{3}%\)", label),
           "balance_label")
    _check(all(not _FORBIDDEN.search(w.text) and w.text not in ("E", "U")
               for row in rows for w in row), "balance_marker")
    amounts, incompatible = _totals(first, durations=False)
    signatures = [fingerprint(label)]
    if mode != "statement":
        _check(incompatible and len(rows) == (2 if mode == "integer" else 3), "control_shape")
    if len(rows) > 1:
        second = rows[-2]
        _positions(second[:-6], (22, 78, 98, 155, 211, 267))
        _check(re.fullmatch("[A-Z]{2}[0-9]{2}", second[0].text)
               and _line(second[1:-6]) == _line(first[1:4] + first[5:-6]), "related_label")
        parts, carry = _totals(second, durations=mode != "integer")
        if mode == "integer":
            _check(parts == amounts, "integer_control")
        if mode == "carry":
            _check(carry, "carry_control")
        signatures.append(fingerprint(_line(second[:-6])))
    if len(rows) == 3:
        count = rows[0]
        _positions(count[:-1], (22, 78, 98))
        _check(count[-1].left == 385
               and re.fullmatch(r"0[0-9][6-9][0-9] \( [A-Z]{6} [1-9][0-9]?", _line(count))
               and int(count[-1].text) <= 31, "balance_count_code")
        signatures.append(fingerprint(_line(count[:-1])))
    return tuple(signatures)


def authorization(layout, *, header_only=False, balance_mode=None):
    """Return evidence. Header and balance witnesses cannot qualify as full statements."""
    _check(type(header_only) is bool and balance_mode in (None, "statement", "integer", "carry")
           and not (header_only and balance_mode), "mode")
    partial = balance_mode == "integer"
    rows = _rows(layout, header_only, balance_mode is not None, partial)
    period, printed = _period(*rows[:3], layout["page_no"])
    badge, heading, fields = _fields(*rows[3:5])
    balances = _balances(rows[5:] if partial else rows[5:-3], balance_mode) if balance_mode else ()
    footer = None if header_only or partial else _footer(*rows[-3:])
    return Authorization(period, badge, printed, heading, None if balance_mode == "carry" else footer,
                         fields, balances)
