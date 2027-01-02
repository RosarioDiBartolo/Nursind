"""Account for every word on a native monthly absence statement, without parsing events."""
from dataclasses import dataclass
from datetime import datetime
import re
from typing import NamedTuple

from core.events.extraction.saved_frame import valid_frame
from core.pipeline.fingerprints import fingerprint


class _Word(NamedTuple):
    text: str
    left: int
    right: int
    y: int


@dataclass(frozen=True)
class Statement:
    signature: str
    period: str
    rows: int
    partial_blanks: tuple[tuple[int, bool, bool], ...]
    currency: tuple[str, str, bool] | None = None
    second_currency: tuple[str, str, bool] | None = None


def _require(ok, reason):
    if not ok:
        raise ValueError(reason)


def _rows(layout):
    _require(valid_frame(layout) and not layout.get("rotation_ccw")
             and layout.get("method") != "ocr" and not layout.get("ocr_deskew_degrees"),
             "layout")
    words = layout["words"]
    _require({w["word_index"] for w in words} == set(range(len(words)))
             and all(w.get("confidence") is None for w in words), "word_binding")
    width, height = layout["width"], layout["height"]
    forbidden = {"E", "U", "TIMBRATURE", "TIMBRATURA", "ENTRATA", "USCITA", "INGRESSO",
                 "ENTRATE", "USCITE", "INGRESSI", "BADGE", "TRANSITO"}
    _require(all(w["text"].upper() not in forbidden and len(w["text"]) > 0
                 and abs((w["x1"] - w["x0"]) * 1000 / width / len(w["text"]) - 5.701) < .01
                 and abs((w["y1"] - w["y0"]) * 1000 / height - 13.4) < .1 for w in words),
             "word_geometry")
    rows = []
    cells = [_Word(w["text"].upper(), round(1000 * w["x0"] / width), round(1000 * w["x1"] / width),
                   round(500 * (w["y0"] + w["y1"]) / height)) for w in words]
    for cell in sorted(cells, key=lambda x: (x.y, x.left)):
        if not rows or cell.y - rows[-1][0].y > 3:
            rows.append([])
        rows[-1].append(cell)
    for row in rows:
        row.sort(key=lambda word: word.left)
        _require(all(a.right <= b.left for a, b in zip(row, row[1:])), "collision")
    return rows


def _line(row):
    return " ".join(w.text for w in row)


def _labels(row, text, lefts):
    _require(_line(row) == text and tuple(w.left for w in row) == lefts, "printed_labels")


def _identity(row, stamp, number):
    texts = [w.text for w in row]
    _require(len(row) in (8, 9) and texts[0] == "MATRICOLA" and texts[2] == "COGNOME"
             and texts[-2] == "MESE" and texts.count("NOME") == 1
             and re.fullmatch(r"[0-9]{4,5}", texts[1])
             and re.fullmatch(r"[0-9]{2}/[0-9]{4}", texts[-1]), "identity")
    pos = texts.index("NOME")
    _require(4 <= pos < len(row) - 3 and row[3].left == 224 and row[pos + 1].left == 430
             and all(re.fullmatch(r"[A-ZÀ-Ü]{2,}(?:'[A-ZÀ-Ü]+)*", t) for t in texts[3:-2])
             and [row[i].left for i in (0, 1, 2, pos, -2, -1)] == [18, 76, 170, 375, 586, 634]
             and len({w.y for w in row}) == 1, "identity_fields")
    _require(len(stamp) == 8 and stamp[0].y == 965 and stamp[-1].text == str(number)
             and tuple(w.left for w in stamp) == (17, 57, 78, 141, 821, 855, 912, 952)
             and re.fullmatch(r"STAMPA DEL [0-9]{2}/[0-9]{2}/[0-9]{4} [0-9]{2}\.[0-9]{2}\.[0-9]{2}"
                              r" MATR\. 1/1 FOGLIO [1-9][0-9]*", _line(stamp)), "stamp")
    try:
        month = datetime.strptime(texts[-1], "%m/%Y")
        printed = datetime.strptime(_line(stamp[2:4]), "%d/%m/%Y %H.%M.%S")
    except ValueError:
        raise ValueError("invalid_date") from None
    _require(month <= printed, "print_order")
    return month.strftime("%Y-%m")


def _head(rows):
    extra = len(rows[0]) == 9
    _labels(rows[0], "ASSENZE FRUITO RESIDUO COMPETENZE FRUITO FRUITO COMP. RESIDUO"
            + (" FERIE" if extra else ""), (17, 410, 460, 513, 584, 634, 745, 790) + ((869,) if extra else ()))
    _labels(rows[1], "RESIDUO", (684,))
    _labels(rows[2], "DEL MESE A.P. TOT. A.P. A.C. PAR. PAR." + (" EXTRA" if extra else ""),
            (404, 427, 469, 530, 590, 639, 748, 799) + ((869,) if extra else ()))
    _require([r[0].y - rows[0][0].y for r in rows] in ([0, 11, 19], [0, 11, 18], [0, 10, 18]),
             "heading_geometry")
    return extra


_COLUMNS = (443, 498, 565, 615, 665, 722, 776, 837, 909)
_CODE = re.compile(r"[A-Z]{3}[A-DF-TV-Z][0-9]{3}[A-DF-TV-Z]")


def _balance(row, extra):
    _require(len(row) >= 8 and row[0].left == 17 and row[0].right == 62 and row[1].left == 105
             and _CODE.fullmatch(row[0].text)
             and len({w.y for w in row}) <= 2 and max(w.y for w in row) - min(w.y for w in row) <= 1,
             "code")
    labels = [word for word in row if word.left < 400]
    _require(len(labels) > 1 and labels[-1].right < 400
             and all(re.fullmatch(r"[A-ZÀ-Ü]+['.]?|[0-9]{2,3}%|-", word.text)
                     and word.text not in ("E", "U") for word in labels[1:]), "description")
    values = {}
    for word in row[len(labels):]:
        _require(word.right in _COLUMNS and word.right not in values
                 and re.fullmatch(r"[0-9]{1,3}\.0", word.text)
                 and abs(word.right - word.left - 5.7 * len(word.text)) <= 1, "balance_cell")
        values[word.right] = int(word.text[:-2])
    _require(set(_COLUMNS) - set(values) <= {565, 776, 909}
             and (909 in values) == extra and (565 in values or 776 not in values), "balance_columns")
    month, previous, total, used_previous, used, left, partial, remaining, holidays = (
        values.get(col, 0) for col in _COLUMNS)
    _require(total - used == left and used_previous <= previous and month <= used_previous + used
             and partial <= total and remaining <= total and holidays == 0, "annual_balance")
    _require(remaining == left or (not remaining and 776 not in values), "partial_balance")
    blank = (bool(remaining), remaining == left) if total and 776 not in values else None
    return [(w.text, w.left, w.right) for w in labels], blank


def _hour_balance(row):
    """Bind all seven durations to their headings and the printed allowance."""
    _require(len(row) == 16 and len({w.y for w in row}) == 1 and _CODE.fullmatch(row[0].text)
             and re.fullmatch(r"PERMESSO RETRIBUITO COMPARTO ART\. [0-9]{2} - [0-9]{2} ORE",
                              _line(row[1:9]))
             and [(w.left, w.right) for w in row] == [
                 (17, 62), (105, 150), (156, 213), (219, 264), (270, 293), (298, 310),
                 (315, 321), (327, 338), (344, 361), (414, 443), (537, 565), (587, 615),
                 (637, 665), (694, 722), (747, 776), (809, 837)]
             and all(re.fullmatch(r"[0-9]{2}:[0-5][0-9]", w.text) for w in row[9:]),
             "hour_fields")
    month, total, previous, used, left, partial, remaining = (
        60 * int(w.text[:2]) + int(w.text[3:]) for w in row[9:])
    _require(total == int(row[7].text) * 60 > 0 and previous == 0
             and month <= used <= total and total - used == left == remaining
             and total == partial, "hour_balance")
    return [(w.text, w.left, w.right) for w in row[:9]], None


def _matrix(rows, extra, *, leave_hours=False):
    _require(not (extra and leave_hours) and len(rows) == (10 if extra else 8 + leave_hours)
             and len({row[0].text for row in rows}) == len(rows)
             and all(19 <= b[0].y - a[0].y <= 21 for a, b in zip(rows, rows[1:])), "balance_rows")
    data = [_hour_balance(row) if leave_hours and i == 6 else _balance(row, extra)
            for i, row in enumerate(rows)]
    return (fingerprint([extra, [labels for labels, _ in data]]),
            tuple((i, *blank) for i, (_, blank) in enumerate(data) if blank is not None))


def _price(row):
    units, cents = map(int, row[7].text.split("."))
    outside = units > 24 or (units == 24 and cents > 0) or cents >= 60
    return fingerprint(row[:7]), fingerprint(row[7]), outside


def _currency(rows):
    """Match the whole unit-price clause and its single right-aligned result."""
    row = rows[2]
    _labels(rows[1], "INDENNITA' DI PRESENZA", (17, 79, 96))
    _require(rows[1][0].y == 61 and len(row) == 8 and all(w.y == 78 for w in row)
             and re.fullmatch(r"B - TURNI H24 \(EURO [1-9],[0-9]{2}\) = [1-9][0-9]?\.[0-9]{2}", _line(row))
             and [w.left for w in row[:7]] == [17, 28, 39, 74, 96, 131, 165]
             and [w.right for w in row[:7]] == [22, 34, 68, 91, 125, 159, 171]
             and row[7].right == 210 and row[7].left == (182 if len(row[7].text) == 5 else 188),
             "currency_role")
    return _price(row)


def _second_price(rows):
    """Keep the entire description, position and unit in the external control signature."""
    row = rows[3]
    _require([r[0].y for r in rows[:5]] == [33, 61, 78, 95, 113]
             and len(row) == 8 and all(w.y == 95 for w in row)
             and re.fullmatch(r"C - [A-Z]{7} [A-Z]{9} \(EURO [1-9]\.[0-9]{2}\) = [1-9][0-9]?\.[0-9]{2}",
                              _line(row))
             and not re.search("ENTR|USCIT|INGRE|TIMBR|TRANSI|BADGE|ORAR|TURN|ORE|GIORNO", _line(row[2:4]))
             and [(w.left, w.right) for w in row] == [
                 (17, 22), (28, 34), (39, 79), (85, 136), (142, 171), (176, 205),
                 (210, 216), (228 if len(row[7].text) == 5 else 233, 256)], "second_price_role")
    return _price(row)


def _availability(row):
    _labels(row, "REPERIBILITA' TURNI INTERI: 0 TURNI PARZIALI ORE: 00:00",
            (17, 154, 189, 254, 347, 381, 432, 473))


def currency_control(layout):
    """Corroborate the adjacent B and C clauses only, independently of the balance grid."""
    rows = _rows(layout)
    _require(len(rows) >= 6, "control_sections")
    period = _identity(rows[0], rows[-1], layout["page_no"])
    _availability(rows[4])
    return period, _currency(rows), _second_price(rows)


def control(layout, *, euro=False, leave_hours=False):
    """Only corroborate a complete column/label sequence. Never attest a control page."""
    _require(type(euro) is bool, "currency_option")
    _require(type(leave_hours) is bool, "leave_option")
    rows = _rows(layout)
    indices = [i for i, row in enumerate(rows) if _line(row).startswith("ASSENZE FRUITO ")]
    ends = [i for i, row in enumerate(rows) if _line(row).startswith("PRESENZA PRESENZA ")]
    _require(len(indices) == len(ends) == 1 and indices[0] + 3 < ends[0], "control_sections")
    start = indices[0]
    extra = _head(rows[start:start + 3])
    signature, blanks = _matrix(rows[start + 3:ends[0]], extra, leave_hours=leave_hours)
    currency = None
    if euro and _line(rows[2]).startswith("B - TURNI H24 "):
        currency = _currency(rows)
    return Statement(signature, _identity(rows[0], rows[-1], layout["page_no"]),
                     ends[0] - start - 3, blanks, currency)


def statement(layout, *, euro=False, leave_hours=False, second_currency=False):
    """Identify a self-contained accounting page without consulting parser classifications."""
    _require(type(euro) is bool, "currency_option")
    _require(type(leave_hours) is bool, "leave_option")
    _require(type(second_currency) is bool and (not second_currency or euro and leave_hours),
             "second_currency_option")
    rows = _rows(layout)
    currency = second = None
    if euro:
        _require(len(rows) == (25 if leave_hours else 26) + second_currency, "row_count")
        currency = _currency(rows)
        if second_currency:
            second = _second_price(rows)
        rows = rows[:2] + rows[3 + second_currency:]
    _require(len(rows) == 24 if leave_hours else len(rows) in (23, 25), "row_count")
    period = _identity(rows[0], rows[-1], layout["page_no"])
    header = ([33, 61, 113, 139, 155, 172, 191, 216, 227, 235, 260] if second_currency
              else [33, 61, 96, 122, 139, 155, 174, 199, 210, 218, 243])
    _require([row[0].y for row in rows[:11]] == header, "header_geometry")
    _labels(rows[1], "INDENNITA' DI PRESENZA", (17, 79, 96))
    _availability(rows[2])
    _labels(rows[3], "RIEPILOGO PASTI", (17, 74))
    _labels(rows[4], "PASTI CONVENZIONATI 0", (17, 51, 194))
    _labels(rows[5], "PASTI INTERI 0", (17, 51, 194))
    meals = rows[6]
    if (euro or leave_hours) and len(meals) == 3:
        _require(re.fullmatch("[0-9]", meals[2].text) and meals[2].left == 194 and meals[2].right == 200
                 and meals[2].y == meals[0].y - 2, "meal_count")
        meals = meals[:2]
    _labels(meals, "BUONI PASTO", (17, 51))
    extra = _head(rows[7:10])
    signature, blanks = _matrix(rows[10:-5], extra, leave_hours=leave_hours)
    _labels(rows[-5], "PRESENZA PRESENZA IN FASCE PRESENZA LIQUIDATA IN FASCE",
            (17, 403, 454, 471, 637, 688, 745, 762))
    _labels(rows[-4], "NUM. ORE DA LIQUIDARE: NUM. ORE DA RECUPERO:",
            (17, 45, 68, 85, 517, 545, 568, 585))
    _labels(rows[-3], "FIRMA RESPONSABILE DI SERVIZIO FIRMA DIRIGENTE", (17, 51, 125, 142, 517, 551))
    _labels(rows[-2], "SONO VISUALIZZATE NEL CARTELLINO MENSILE LE INFORMAZIONI CONSOLIDATE ALLA DATA DI STAMPA",
            (17, 45, 119, 142, 205, 250, 267, 342, 410, 438, 467, 484))
    _require(all(abs(rows[i][0].y - rows[i - 1][0].y - delta) <= 1
                 for i, delta in zip(range(-5, -1), (25, 74, 33, 33), strict=True)), "footer_geometry")
    return Statement(signature, period, len(rows) - 15, blanks, currency, second)
