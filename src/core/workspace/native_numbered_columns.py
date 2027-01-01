"""Numbered entry and exit columns with an independently balanced service summary."""

import re


_SERIES = "Data Turn Ent-1 Usc-1 Ent-2 Usc-2 Mens Calc Cont. Model Dovut Turno Debit PD Guardia AggObb caus. Giustificativo"
_ORIGINS = (.11, 27.11, 54.11, 91.91, 129.71, 167.51, 205.31, 243.11, 270.11, 307.91,
            345.71, 388.91, 437.51, 486.11, 502.31, 545.51, 588.71, 626.51)


def _fixed(words, origins):
    """Fixed-pitch print, in points. Compare both ends of each word."""
    return len(words) == len(origins) and all(
        abs(w["x0"] - x) <= .02 and abs(w["x1"] - x - 5.4 * len(w["text"])) <= .02
        and abs(w["y1"] - w["y0"] - 6) <= .02 for w, x in zip(words, origins))


def numbered_columns(row):
    """Derive direction only from each literal Ent-N or Usc-N header."""
    if (" ".join(w["text"] for w in row) != _SERIES or not _fixed(row, _ORIGINS)
            or max(w["y0"] for w in row) - min(w["y0"] for w in row) > .02):
        return None
    cols = [(w["x0"] - 5.4, w["x1"] + 5.4, w["text"][0]) for w in row[2:6]]
    return cols[0][0], cols[-1][1], cols


def _reported_hours(words, *, summary=False):
    """Reject loose time-like values away from the adjacent total columns."""
    ends = ((561.71, 604.91, 648.11) if summary else
            (237.71, 264.71, 297.11, 334.91, 372.71, 410.51, 421.31, 459.11, 464.51, 621.11))
    pattern = r"[0-9]{1,2}:[0-5][0-9]" if summary else r"!?[0-9]{1,2},[0-5][0-9]-?!?"
    used = set()
    for w in words:
        if not re.search(r"[0-9]{3}|[0-9][.,:][0-9]", w["text"]):
            continue
        slot = next((x for x in ends if abs(x - w["x1"]) <= .02), None)
        if slot is None or slot in used or not re.fullmatch(pattern, w["text"]):
            return False
        used.add(slot)
    return True


def _check_day(row, offset, columns, anchored):
    if (offset != 2 or abs(row[0]["x0"] - .11) > .02 or abs(row[1]["x1"] - 27.11) > .02
            or any(a["x1"] > b["x0"] + .02 for a, b in zip(row, row[1:]))):
        return False
    if len(row) > offset and row[offset]["text"] in ("REC", "FFF", "RRR"):
        if abs(row[offset]["x1"] - 48.71) > .02:
            return False
        offset += 1
    for j, word in enumerate(row[offset:], offset):
        if word["x0"] > 199.89:
            return (abs(word["x0"] - 199.91) <= .02
                    and re.fullmatch(r"!(?:[0-9]{2},[0-5][0-9]!)?", word["text"])
                    and _reported_hours(row[j:]))
        if (word["word_index"] not in anchored or not re.fullmatch(r"[0-9]{1,2},[0-5][0-9]", word["text"])
                or not any(abs(word["x1"] - w["x1"]) <= .02 for w in columns)
                or not _fixed([word], [word["x1"] - len(word["text"]) * 5.4])):
            return False
    return False


def numbered_balances(rows, start, days, anchored):
    """Two literal accounting labels before the first column, bracketed by balanced totals."""
    last = max(days)
    if (len(days) != last - start or len(rows) <= last + 16
            or any(w["word_index"] in anchored for row in [rows[start], *rows[last + 1:]] for w in row)):
        return set()
    for i, (_, offset) in days.items():
        if (min(w["y0"] for w in rows[i]) <= max(w["y1"] for w in rows[i - 1])
                or not _check_day(rows[i], offset, rows[start][2:6], anchored)):
            return set()
    for j, row in enumerate(rows[last + 1:], 1):
        # Before the stamp band only a paired service label (checked below)
        # or a separate, two-code accounting row can have a compact number.
        skip = 0
        if j in (13, 14):
            skip = 3
        elif (j > 16 and len(row) > 3 and row[0]["text"] == "!"
              and _fixed(row[:3], [.11, 10.91, 32.51])
              and all(re.fullmatch(r"[0-9]{3}", w["text"]) for w in row[1:3])):
            skip = 3
        if any(w["x0"] < 199.89 and re.search(r"[0-9]{3}|[0-9][.,:][0-9]", w["text"]) for w in row[skip:]):
            return set()
    amounts = []
    for j in range(11, 17):
        row = rows[last + j]
        body = [w for w in row if w["x0"] < 333]
        top = row[0]["y0"]
        if (abs(top - rows[last + j - 1][0]["y0"] - 6.36) > .02
                or not _reported_hours(row[len(body):], summary=True)
                or any(abs(w["y0"] - top) > .02 for w in row)):
            return set()
        if j in (11, 15):
            if not _fixed(body, [205.31]) or body[0]["text"] != "----------":
                return set()
            continue
        label = " ".join(w["text"] for w in body[:-1])
        if j in (12, 16):
            expected, origins = "Totale progressivo", [.11, 37.91]
        else:
            expected = "RIS e 118 " + ("timbrato" if j == 13 else "liquidato")
            origins = [.11, 21.71, 32.51, 54.11]
        if label != expected or not _fixed(body[:-1], origins):
            return set()
        text = body[-1]["text"]
        number = text.rstrip("-")
        if (not re.fullmatch(r"[0-9]{1,3},[0-5][0-9]-?", text)
                or not _fixed(body[-1:], [253.91 - 5.4 * len(number)])):
            return set()
        amounts.append((int(number[:-3]) * 60 + int(number[-2:])) * (-1 if text.endswith("-") else 1))
    if sum(amounts[:3]) != amounts[3] or amounts[1] < 0 or amounts[2] > 0:
        return set()
    return {last + 13, last + 14}
