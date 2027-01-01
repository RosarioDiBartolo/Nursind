"""Printed labels and corroborating shift codes on a complete native calendar."""

from datetime import datetime
import re


_FIELDS = {
    1: "fest.soppresse spettanti", 2: "fest.soppresse residue",
    3: "pd turno", 4: "+ fatto mese",
    5: "ferie ap spettanti", 6: "ferie ap residue",
    7: "pd ore", 8: "- dovuto",
    9: "congedo ordinario spettante", 10: "congedo ordinario residuo",
    11: "+ repe maturata", 12: "= saldo mese",
    13: "ferie aapp spettanti", 14: "ferie aapp residue",
    15: "- repe pagata", 16: "+ saldo mese precedente",
    17: "ferie rx spettanti", 18: "ferie rx residue",
    19: "ind. festiva", 20: "- straordinario pagato",
    21: "ferie anestesiologiche spettanti", 22: "ferie anestesiologiche residue",
    23: "ind.notturna", 24: "compensazione",
    25: "+ permesso motivi personali", 26: "+ residuo ore anni precedenti",
    27: "+ permesso visite mediche", 28: "= saldo definitivo",
    29: "indennità turno 24h", 42: "ind. di turno art.106-co2-ccnl 2019-",
    43: "ind. di operat. art.107-co2 5.00e", 45: "ind. di ps art.107-co4 (2019-21)",
    46: "indennita festiva ccnl 02/11/2022",
}
_HOURS = {4, 7, 8, 11, 12, 15, 16, 20, 23, 24, 25, 26, 27, 28, 46}
_BASE = [1, 2, 3, 4, 9, 10, 7, 8, 5, 6, 11, 12, *range(13, 26)]
_DURATION = re.compile(r"-?[0-9]{2,3}:[0-5][0-9]")


def _field(words, values):
    number = words[0]["text"]
    if not re.fullmatch("[1-9][0-9]?", number):
        return False
    key = int(number)
    label = " ".join(w["text"].lower() for w in words[1:-1])
    if key in values or _FIELDS.get(key) != label:
        return False
    value = words[-1]["text"]
    if key == 43 and words[-2]["text"] != "5.00E":
        return False
    if key in _HOURS:
        if not _DURATION.fullmatch(value) or value.startswith("-") and key not in (12, 16, 28):
            return False
        hours = int(value.lstrip("-")[:-3])
        values[key] = (hours * 60 + int(value[-2:])) * (-1 if value.startswith("-") else 1)
    elif re.fullmatch("[0-9]{1,2}", value):
        values[key] = int(value)
    else:
        return False
    return True


def _statement(rows):
    # Derive the repeated grid from the first two numbered fields.
    if len(rows[0]) < 8:
        return False
    origin, end = rows[0][0]["x1"], rows[0][3]["x1"]
    step = rows[0][4]["x1"] - origin
    if not origin < end < origin + step or not .8 < (end - origin) / step < .95:
        return False
    values = {}
    for i, row in enumerate(rows):
        offset = 0
        for column in range(4):
            if offset == len(row):
                if i < 7:
                    return False
                break
            limit = end + column * step
            start = offset
            while offset < len(row) and row[offset]["x1"] <= limit + .25:
                offset += 1
            cell = row[start:offset]
            if (len(cell) < 3 or abs(cell[0]["x1"] - origin - column * step) > .25
                    or not 1 <= cell[1]["x0"] - cell[0]["x1"] <= 4
                    or abs(cell[-1]["x1"] - limit) > .25 or not _field(cell, values)):
                return False
        if offset != len(row):
            return False
    return (list(values)[:25] == _BASE and re.fullmatch(
                r"(?:26 )?27 (?:29 |42 )?(?:43 45 |45 43 |43 |45 )?(?:46 )?28",
                " ".join(map(str, list(values)[25:])))
            and values[4] - values[8] - values[20] == values[12]
            and values[12] + values[16] == values[28])


_LEAVE_ROWS = (
    "fest.soppresse spettanti", "fest.soppresse residue",
    "ferie anno precedente spettanti", "ferie anno precedente residue",
    "ferie anno in corso spettanti", "ferie anno in corso residue",
    "ferie anni precedenti residue", "ferie totali fruite", "ferie totali residue",
)


def _leave_balance(rows):
    # This alternative form has no accounting clocks in the punch band.
    if len(rows) != len(_LEAVE_ROWS):
        return False
    start = rows[0][0]["x1"]
    values = []
    for i, (row, label) in enumerate(zip(rows, _LEAVE_ROWS)):
        n = len(label.split()) + 2
        if (len(row) <= n or row[0]["text"] != str(4 * i + 1)
                or " ".join(w["text"].lower() for w in row[1:n-1]) != label
                or abs(row[0]["x1"] - start) > .25
                or not re.fullmatch(r"-?[0-9]{1,2}", row[n-1]["text"])):
            return False
        if i == 0:
            end = row[n-1]["x1"]
        if abs(row[n-1]["x1"] - end) > .25 or row[n]["x0"] <= end:
            return False
        values.append(int(row[n-1]["text"]))
    a, b, x, y, z, t, u, used, left = values
    return (min(a, b, x, y, z, t, u, left) >= 0 and used <= 0
            and b + y + t + u == left and (a - b) + (x - y) + (z - t) == -used)


def numbered_statement(rows, last, header, right, anchored):
    """Prove the exact ledger type, never infer a section from a single keyword."""
    if (len(rows) - last not in (11, 12)
            or [w["text"].lower() for w in header[:3]] != ["giorno", "timbrature", "mensa"]):
        return False
    total, *fields, footer = rows[last+1:]
    if (len(total) < 3 or total[0]["text"].lower() != "totali"
            or any(w["x0"] < right or not _DURATION.fullmatch(w["text"]) for w in total[1:])
            or any(re.search(r"\d|^(?:[eu]|entrata|uscita)$", w["text"], re.I)
                   for w in footer if w["x0"] < right)):
        return False
    try:
        datetime.strptime(" ".join(w["text"] for w in footer[-2:]), "%d/%m/%Y %H:%M:%S")
    except ValueError:
        return False
    previous = rows[last]
    for row in rows[last+1:]:
        if (min(w["y0"] for w in row) <= max(w["y1"] for w in previous)
                or max(w["y0"] for w in row) >= min(w["y1"] for w in row)
                or any(a["x1"] > b["x0"] for a, b in zip(row, row[1:]))
                or any(w["word_index"] in anchored or len(w["text"].split()) != 1 for w in row)):
            return False
        previous = row
    if len(fields) == 9:
        return 'leave' if _leave_balance(fields) else None
    return 'ledger' if _statement(fields) else None


# Literal leave descriptions backed by independently printed causali lists.
# A bare (HHMM), a different code or the same words on another form do not qualify.
_ABSENCE = {"ferie (1000)", "malattia 100% (1500)", "infortunio (1510)"}
_NOTED = re.compile(r"(?:([EeUu][0-9]{4})-STRCV|(([eu])[0-9]{2}:[0-9]{2}\[[0-9]{2}\])-(EE|UU))")


def _day_label(row, first_clock, anchored):
    if (not row or " ".join(w["text"].lower() for w in row) not in _ABSENCE
            or any(w["word_index"] in anchored or len(w["text"].split()) != 1 for w in row)):
        return False
    height = row[0]["y1"] - row[0]["y0"]
    return (.1 * height <= row[0]["x0"] - first_clock <= .2 * height
            and all(.2 * height <= b["x0"] - a["x1"] <= .35 * height for a, b in zip(row, row[1:])))


def _signed(word, anchored):
    match = _NOTED.fullmatch(word["text"])
    if not match or word["word_index"] not in anchored or match[3] and match[3].upper() * 2 != match[4]:
        return word
    return dict(word, text=match[1] or match[2])



def _calendar(rows, days, right, anchored, labels):
    """The leave label must occupy the entire band. No free code alongside a clock."""
    for i, (_, offset) in days.items():
        row = rows[i]
        body = [w for w in row[offset:] if w["x0"] < right]
        line = row[:offset] + body
        if (min(w["y0"] for w in line) <= max(w["y1"] for w in rows[i-1])
                or max(w["y0"] for w in line) >= min(w["y1"] for w in line)
                or any(a["x1"] > b["x0"] for a, b in zip(line, line[1:]))):
            raise ValueError("ambiguous_note")
        if not body or i in labels:
            continue
        if any(w["word_index"] in anchored for w in body):
            for j, word in enumerate(body):
                if word["word_index"] in anchored:
                    continue
                if (not j or word["text"] not in ("I", "w", "M") or body[j-1]["word_index"] not in anchored
                        or word["x0"] - body[j-1]["x1"] > (word["y1"] - word["y0"]) / 2):
                    raise ValueError("unbound_note")
        elif (body[0]["text"].lower() in {"ferie", "infortunio", "malattia"}
              or not re.fullmatch(r"\([0-9]{4,5}\)", body[-1]["text"])):
            raise ValueError("unknown_note")


def printed_notes(rows, start, days, band, anchored):
    """Offer only a complete numbered statement or an anchored signed-clock annotation."""
    if band[2] or band[0] != 0 or len(days) != max(days) - min(days) + 1:
        return set(), set()
    header = rows[start]
    last = max(days)
    statement = numbered_statement(rows, last, header, band[1], anchored)
    if statement:
        first = set()
        for i, (_, offset) in days.items():
            body = rows[i][offset:]
            if body and body[0]["word_index"] in anchored:
                first.add(body[0]["x0"])
        labels = set()
        if len(first) == 1:
            origin, = first
            for i, (_, offset) in days.items():
                row = rows[i]
                phrase = [w for w in row[offset:] if w["x0"] < band[1]]
                if (phrase and row[offset-1]["x1"] < origin and phrase[-1]["x1"] <= band[1]
                        and _day_label(phrase, origin, anchored)):
                    labels.add(i)
        _calendar(rows, days, band[1], anchored, labels)
        return labels, set(range(last+2, last+10)) if statement == 'ledger' else set()
    if [w["text"].lower() for w in header[:2]] == ["gg", "timbrature"]:
        _calendar(rows, days, band[1], anchored, set())
        for i, (_, offset) in days.items():
            row = rows[i]
            rows[i] = row[:offset] + [_signed(w, anchored) if header[1]["x0"] <= w["x0"] and w["x1"] <= band[1]
                                      else w for w in row[offset:]]
    return set(), set()


_SHIFT_HEADER = "GG Timbrature Timbr. Mensa Assenze Teoriche Lavorate D N DF NF Scostam. Ore escl. Turni Rep. Turni"
_SHIFT_ENDS = (23.6, 93., 253., 281.8, 329.6, 441.2, 486.2, 507.4, 537.4,
               569.8, 599.8, 658.2, 680.8, 709.6, 744., 768., 825.)
_SHIFT_MARKS = {"0": "", "1": "EU", "2": "EU", "3U": "U", "3E": "E", "3U,3E": "UE"}


def _reported_totals(words):
    # Right edges of printed hour totals, in saved points. No extra or repeated slot.
    ends = (432, 477, 518, 548, 578, 608, 659, 709)
    if words and words[0]["x1"] < ends[0] - 25:
        x = words[0]["x1"]
        if (not re.fullmatch(r"GG-(?:D(?:RIP|FER|REC|MAL|104)0[3-8]1[GH]|[A-Z]{3,5})", words[0]["text"])
                or abs(x - 348.8) > .1):
            return False
        words = words[1:]
    prev = -1
    for w in words:
        slot = next((i for i, end in enumerate(ends) if abs(w["x1"] - end) < .1), -1)
        if slot <= prev or not re.fullmatch(r"-?[0-9]{2}:[0-5][0-9]", w["text"]):
            return False
        prev = slot
    return True


def _shift_day(row, offset, header, right, anchored):
    """Validate a right-aligned shift code against explicit stamps, never supply a direction."""
    field = header[-1]
    height = field["y1"] - field["y0"]
    code = row[-1]
    token = code["text"]
    if (offset != 2 or token not in _SHIFT_MARKS or code["word_index"] in anchored
            or row[-2]["x1"] > header[-3]["x0"] or code["x0"] <= field["x0"]
            or abs(code["x1"] - field["x1"] - .25 * height) > .01
            or abs(code["x1"] - code["x0"] - .6 * height * len(token)) > .01
            or abs(code["y0"] - row[0]["y0"]) > .01 or abs(code["y1"] - row[0]["y1"]) > .01
            or abs(code["y1"] - code["y0"] - height) > .01
            or max(w["y0"] for w in row) >= min(w["y1"] for w in row)
            or any(a["x1"] > b["x0"] for a, b in zip(row, row[1:]))):
        return None
    stamps = [w for w in row[offset:] if w["x0"] < right]
    signs = _SHIFT_MARKS[token]
    if len(stamps) != len(signs) or not _reported_totals(row[offset + len(stamps):-1]):
        return None
    for j, (stamp, sign) in enumerate(zip(stamps, signs)):
        if (stamp["word_index"] not in anchored or stamp["x1"] > right
                or not re.fullmatch(sign + r"[0-9]{2}:[0-9]{2}\[[0-9]{4}\]", stamp["text"])
                or abs(stamp["x0"] - header[1]["x0"] - (.125 + 10.625 * j) * height) > .01
                or abs(stamp["x1"] - stamp["x0"] - .6 * height * len(stamp["text"])) > .01
                or abs(stamp["y0"] - code["y0"]) > .01 or abs(stamp["y1"] - code["y1"]) > .01):
            return None
    if len(stamps) == 2 and stamps[0]["text"][1:6] >= stamps[1]["text"][1:6]:
        return None
    return token


def shift_pairs(rows, start, days, band, anchored):
    """A second Turni column may corroborate a U,E pair already printed in full."""
    header = rows[start]
    if (" ".join(w["text"] for w in header) != _SHIFT_HEADER or len(header) != len(_SHIFT_ENDS)
            or any(abs(w["x1"] - x) > .1 for w, x in zip(header, _SHIFT_ENDS))
            or any(w["word_index"] in anchored for w in header)
            or len(days) != max(days) - start or band != (0, header[2]["x0"], [])
            or any(len(w["text"].split()) != 1 for w in header)
            or any(a["x1"] > b["x0"] for a, b in zip(header, header[1:]))
            or max(w["y0"] for w in header) >= min(w["y1"] for w in header)):
        return set()
    codes = {}
    for i, (_, offset) in days.items():
        if min(w["y0"] for w in rows[i]) <= max(w["y1"] for w in rows[i-1]):
            return set()
        code = _shift_day(rows[i], offset, header, band[1], anchored)
        if not code:
            return set()
        codes[i] = code
    pairs = {i for i, code in codes.items() if code == "3U,3E"}
    if any(codes.get(i - 1) != "3E" or codes.get(i + 1) != "3U" for i in pairs):
        return set()
    return pairs
