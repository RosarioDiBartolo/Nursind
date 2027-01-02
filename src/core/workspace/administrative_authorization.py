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


def _check(ok, reason):
    if not ok:
        raise ValueError(reason)


def _rows(layout, header_only):
    _check(valid_frame(layout) and not layout.get("rotation_ccw")
           and not layout.get("ocr_deskew_degrees") and layout.get("method") != "ocr", "layout")
    words = layout["words"]
    _check({w["word_index"] for w in words} == set(range(len(words)))
           and all(w.get("confidence") is None for w in words), "word_binding")
    sx, sy = 1000 / layout["width"], 1000 / layout["height"]
    rows = []
    for w in sorted(words, key=lambda a: a["y0"] + a["y1"]):
        y = round((w["y0"] + w["y1"]) * sy / 2)
        if not rows or y - rows[-1][0].y > 3:
            if header_only and len(rows) == 5:
                break
            rows.append([])
        text = w["text"].upper()
        width, height = {2: (11.13, 13.10), 3: (9.07, 10.68)}.get(len(rows), (8.10, 9.54))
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


def authorization(layout, *, header_only=False):
    """Extract evidence only. A header can never qualify as a whole sheet."""
    _check(type(header_only) is bool, "mode")
    rows = _rows(layout, header_only)
    period, printed = _period(*rows[:3], layout["page_no"])
    badge, heading, fields = _fields(*rows[3:5])
    return Authorization(period, badge, printed, heading, None if header_only else _footer(*rows[5:]), fields)
