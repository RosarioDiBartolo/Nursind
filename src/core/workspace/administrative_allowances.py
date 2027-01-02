"""Printed allowance clauses and compact balances on native monthly statements."""
import re
from typing import NamedTuple

from core.events.extraction.saved_frame import valid_frame
from core.pipeline.fingerprints import fingerprint
from core.workspace import administrative_zero as sheet


class Allowance(NamedTuple):
    primary: str
    secondary: str | None
    amount: str
    outside_clock: bool


def _rows(layout):
    """Keep the original E token. Only the conjunction slot can contain it."""
    sheet._require(valid_frame(layout) and not layout.get("rotation_ccw")
                   and not layout.get("ocr_deskew_degrees") and layout.get("method") != "ocr", "layout")
    words = layout["words"]
    sheet._require({w["word_index"] for w in words} == set(range(len(words))), "indices")
    cells = []
    for w in words:
        text = w["text"].upper()
        width = 1000 / layout["width"]
        height = 1000 / layout["height"]
        sheet._require(text and w.get("confidence") is None
                       and abs((w["x1"] - w["x0"]) * width / len(text) - 5.701) < .01
                       and abs((w["y1"] - w["y0"]) * height - 13.4) < .1, "word_geometry")
        cells.append(sheet._Word(text, round(w["x0"] * width), round(w["x1"] * width),
                                 round((w["y0"] + w["y1"]) * height / 2)))
    rows = []
    for cell in sorted(cells, key=lambda x: (x.y, x.left)):
        if not rows or cell.y - rows[-1][0].y > 3:
            rows.append([])
        rows[-1].append(cell)
    forbidden = {"U", "TIMBRATURE", "TIMBRATURA", "ENTRATA", "USCITA", "INGRESSO",
                 "ENTRATE", "USCITE", "INGRESSI", "BADGE", "TRANSITO"}
    for i, row in enumerate(rows):
        row.sort(key=lambda word: word.left)
        sheet._require(all(a.right <= b.left for a, b in zip(row, row[1:])), "collision")
        for j, word in enumerate(row):
            sheet._require(word.text not in forbidden and (word.text != "E" or
                           (i, j, word.left, word.right, word.y) == (3, 5, 262, 267, 95)), "event_marker")
    sheet._require(len(rows) >= 6, "sections")
    return rows, sheet._identity(rows[0], rows[-1], layout["page_no"])


def _third(row, amount):
    """Keep the article number, paragraph and every word in the corroborated signature."""
    sheet._require(len(row) == 11 and all(w.y == 112 for w in row)
                   and re.fullmatch(r"[A-Z]{8} - IND\. [A-Z]{4}\. [A-Z]{2} ART\. [1-9][0-9]{2} "
                                    r"C\.[0-9] [A-Z]{7} =", sheet._line(row[:-1]))
                   and not re.search(r"\b(?:ENTR|USCI|INGRE|TIMBR|TRANSI|BADG|ORARI)", sheet._line(row[:-1]))
                   and row[-1].text == amount and [(w.left, w.right) for w in row] == [
                       (17, 62), (68, 74), (79, 102), (108, 136), (142, 153), (159, 182),
                       (188, 205), (210, 228), (233, 273), (279, 285),
                       (296 if len(amount) == 5 else 302, 324)], "third_allowance")
    return fingerprint(row[:-1])


def _allowance(rows, paired, triple):
    sheet._require(type(triple) is bool and (not triple or paired), "triple_option")
    sheet._require([r[0].y for r in rows[:3]] == [33, 61, 78], "title_geometry")
    sheet._labels(rows[1], "INDENNITA' DI PRESENZA", (17, 79, 96))
    primary = rows[2]
    sheet._require(len(primary) == 6 and all(w.y == 78 for w in primary)
                   and re.fullmatch(r"([1-9])T - \1 TURNI = [1-9][0-9]?\.[0-9]{2}", sheet._line(primary))
                   and [(w.left, w.right) for w in primary] == [
                       (17, 28), (34, 39), (45, 51), (57, 85), (91, 96),
                       (108 if len(primary[-1].text) == 5 else 114, 136)], "allowance")
    amount = primary[-1].text
    secondary = None
    if paired:
        row = rows[3]
        sheet._require(len(row) == 11 and all(w.y == 95 for w in row)
                       and re.fullmatch(r"[A-Z]{6} - [A-Z]{7} [A-Z]{6}-[A-Z]{4} [A-Z]{6}-[A-Z]{6} "
                                        r"E [A-Z]{4} \([0-9]{4} [A-Z]{4}\) =", sheet._line(row[:-1]))
                       and not re.search(r"\b(?:ENTR|USCI|INGRE|TIMBR|TRANSI|BADG|ORARI)|(?:[01]\d|2[0-4])[0-5]\d",
                                         sheet._line(row[:-1]))
                       and row[-1].text == amount and [(w.left, w.right) for w in row] == [
                           (17, 51), (57, 62), (68, 108), (114, 176), (182, 256), (262, 267),
                           (273, 296), (302, 330), (336, 364), (370, 376),
                           (387 if len(amount) == 5 else 393, 416)], "paired_allowance")
        secondary = fingerprint(row[:-1])
    if triple:
        secondary = fingerprint([secondary, _third(rows[4], amount)])
    availability = rows[3 + paired + triple]
    sheet._availability(availability)
    sheet._require(availability[0].y == (130 if triple else 113 if paired else 96), "availability")
    units, fraction = map(int, amount.split("."))
    outside = units > 24 or (units == 24 and fraction > 0) or fraction >= 60
    return Allowance(fingerprint(primary[:-1]), secondary, fingerprint(amount), outside)


def header_control(layout, *, triple=False):
    """All clauses and the printed amount must agree on every header witness."""
    rows, period = _rows(layout)
    return period, _allowance(rows, True, triple)


def _day_credit(row, period):
    """Include the full reference and the day balance in the witnessed signature."""
    sheet._require(len(row) == 15 and len({w.y for w in row}) == 1
                   and [(w.left, w.right) for w in row] == [
                       (17, 62), (105, 133), (139, 184), (190, 196), (201, 207), (213, 247),
                       (426, 443), (481, 498), (548, 565), (598, 615), (648, 665), (705, 722),
                       (758, 776), (820, 837), (891, 909)], "day_columns")
    sheet._require(re.fullmatch(r"[A-DF-TV-Z]([1-9][0-9]{2})[0-9]{3}G LEGGE \1/(?:19|20)[0-9]{2} - A GIORNI",
                                sheet._line(row[:6])) and row[2].text[-4:] <= period[:4], "day_reference")
    sheet._require(all(re.fullmatch(r"[0-9]\.0", w.text) for w in row[6:]), "day_format")
    month, previous, total, used_previous, used, left, partial, remaining, holidays = (
        int(w.text[0]) for w in row[6:])
    sheet._require(month == total == used == partial > 0
                   and previous == used_previous == left == remaining == holidays == 0, "day_balance")
    return [(w.text, w.left, w.right) for w in row], None


def _grid(rows, start, end, period, day_credit):
    sheet._require(type(day_credit) is bool, "day_option")
    sheet._require(sheet._head(rows[start:start + 3]), "missing_extra_column")
    matrix = rows[start + 3:end]
    sheet._require(len(matrix) in ((7,) if day_credit else (6, 7))
                   and len({r[0].text for r in matrix}) == len(matrix)
                   and all(19 <= b[0].y - a[0].y <= 21 for a, b in zip(matrix, matrix[1:])), "balance_rows")
    data = [_day_credit(matrix[0], period)] if day_credit else []
    offset = len(data)
    data.extend(sheet._balance(row, True) for row in matrix[offset:offset + 6])
    if not day_credit and len(matrix) == 7:
        hour = matrix[-1]
        sheet._require(len(hour) == 17 and hour[-1].text == "0.0" and hour[-1].right == 909
                       and hour[-1].y == hour[0].y, "hour_extra")
        data.append(sheet._hour_balance(hour[:-1]))
    signature = fingerprint([True, [labels for labels, _ in data]])
    blanks = tuple((i, *role) for i, (_, role) in enumerate(data) if role is not None)
    return sheet.Statement(signature, period, len(matrix), blanks)


def grid_control(layout, *, day_credit=False):
    """Confirm only the complete grid between its own printed boundaries."""
    rows, period = _rows(layout)
    starts = [i for i, row in enumerate(rows) if sheet._line(row).startswith("ASSENZE FRUITO ")]
    ends = [i for i, row in enumerate(rows) if sheet._line(row).startswith("PRESENZA PRESENZA ")]
    sheet._require(len(starts) == len(ends) == 1 and starts[0] + 3 < ends[0], "grid_sections")
    return _grid(rows, starts[0], ends[0], period, day_credit)


def _band_labels(before, after):
    sheet._labels(before, "PRESENZA PRESENZA IN FASCE PRESENZA LIQUIDATA IN FASCE",
                  (17, 403, 454, 471, 637, 688, 745, 762))
    sheet._labels(after, "NUM. ORE DA LIQUIDARE: NUM. ORE DA RECUPERO:",
                  (17, 45, 68, 85, 517, 545, 568, 585))


def _bands(rows):
    """Verify a single overtime row with the same four durations in both groups."""
    before, row, after = rows[-6:-3]
    _band_labels(before, after)
    sheet._require(all(len({w.y for w in line}) == 1 for line in (before, row, after))
                   and row[0].y - before[0].y in (16, 17) and after[0].y - before[0].y == 74
                   and len(row) == 12 and sheet._line(row[:4]) == "P STRAORDINARIO IN PAGAMENTO"
                   and [(w.left, w.right) for w in row] == [
                       (17, 22), (106, 180), (186, 197), (203, 254), (403, 431), (445, 474),
                       (488, 517), (531, 559), (641, 670), (684, 713), (727, 755), (770, 798)]
                   and all(re.fullmatch(r"[0-9]{2}:[0-5][0-9]", w.text) for w in row[4:]), "band_fields")
    values = [60 * int(w.text[:2]) + int(w.text[3:]) for w in row[4:]]
    sheet._require(values[:4] == values[4:] and any(values), "band_durations")
    first = values[:4]
    return max(first) > 1440, len(set(first)) == 4 and min(first) > 0 and sum(first) > 1440


def band_control(layout):
    """Each disjoint witness can establish just one of the two required properties."""
    rows, period = _rows(layout)
    long, distinct = _bands(rows)
    sheet._require(long != distinct, "band_witness")
    return period, "long" if long else "distinct"


def statement(layout, *, triple=False, bands=False, day_credit=False):
    """Classify every token. Independent witnesses and surface receipts remain mandatory."""
    rows, period = _rows(layout)
    paired = len(rows[3]) == 11
    sheet._require(type(triple) is bool and type(bands) is bool and type(day_credit) is bool
                   and not (triple and (bands or day_credit)), "sheet_options")
    if bands:
        _bands(rows)
        rows = rows[:-5] + rows[-4:]
    start = 8 + paired + triple
    sheet._require(len(rows) - start - 8 in (6, 7), "row_count")
    clause = _allowance(rows, paired, triple)
    positions = ((130, 155, 172, 189, 208, 233, 244, 252, 276) if triple
                 else (113, 139, 155, 172, 191, 216, 227, 235, 260) if paired
                 else (96, 122, 139, 155, 174, 199, 210, 218, 243))
    sheet._require(tuple(row[0].y for row in rows[start - 5:start + 4]) == positions, "header_geometry")
    sheet._labels(rows[start - 4], "RIEPILOGO PASTI", (17, 74))
    sheet._labels(rows[start - 3], "PASTI CONVENZIONATI 0", (17, 51, 194))
    sheet._labels(rows[start - 2], "PASTI INTERI 0", (17, 51, 194))
    meals = rows[start - 1]
    if len(meals) == 3:
        qty = meals[2]
        sheet._require(re.fullmatch(r"[0-9]|[1-9][0-9]", qty.text) and int(qty.text) <= 31
                       and qty.left == 200 - 6 * len(qty.text) and qty.right == 200
                       and qty.y == meals[0].y - 2, "meal_count")
        meals = meals[:2]
    sheet._labels(meals, "BUONI PASTO", (17, 51))
    if not bands:
        _band_labels(rows[-5], rows[-4])
    sheet._labels(rows[-3], "FIRMA RESPONSABILE DI SERVIZIO FIRMA DIRIGENTE", (17, 51, 125, 142, 517, 551))
    sheet._labels(rows[-2], "SONO VISUALIZZATE NEL CARTELLINO MENSILE LE INFORMAZIONI CONSOLIDATE ALLA DATA DI STAMPA",
                  (17, 45, 119, 142, 205, 250, 267, 342, 410, 438, 467, 484))
    sheet._require(all(abs(rows[i][0].y - rows[i - 1][0].y - dy) <= 1
                       for i, dy in zip(range(-5, -1), (25, 74, 33, 33), strict=True)), "footer_geometry")
    return _grid(rows, start, len(rows) - 5, period, day_credit), clause
