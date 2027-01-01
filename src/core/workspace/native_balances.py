"""Checked compact-stamp forms with daily totals and an eight-column leave ledger."""

import re


_HEAD = "GG Timbrature Giustificativi Deb.gg LAV. Scost(+)Scost.ne BP"
_PAID = "Presenze FerD FerN FesD FesN Totale Pres.liquidata totale"
_LEAVE = "Assenze del mese Comp.prec. Comp.corr. Fruito prec. Fruito corr. Res.prec. Res.corr. Res.TOT."
_TYPES = {
    "003 STRAORDINARIO PRONTA DISPONIBILITA\u2019",
    "016 PREST.AGG.riduzione liste di attesa",
    "018 Straord.festivo infraset.le a pagamento",
}
_LABELS = {
    "A-01 (G) FERIE", "A-04 (G) FESTIVITA' SOPPRESSE", "A-02 (G) FERIE AGGIUNTIVE RX",
    "PB36 (H) Permesso breve da recuperare 36 ore anno", "VMH (H) VISITA MEDICA AD ORE",
    "C-04 (H) DIRITTO ALLO STUDIO 150 ORE",
    *(f"E-52*{i} (G) {i}*Mal.figlio 4-14aa dlgs 151/01 non retr" for i in range(1, 4)),
}
_HOURS = r"[0-9]{2,3}\.[0-5][0-9]"
_LEAVE_COLS = (234.4, 272.8, 322.4, 368.8, 420., 466.4, 512., 556.8)
# Saved coordinates in points. Reject a different print scale or column grid.
_DAILY = (461.6, 490.4, 525.6, 552., 580.8)


def _line(words):
    return " ".join(w["text"] for w in words)


def _aligned(words, positions, edge="x1"):
    return len(words) == len(positions) and all(
        abs(w[edge] - x) <= .1 for w, x in zip(words, positions))


def _amount(raw):
    if not re.fullmatch("-?" + _HOURS, raw):
        raise ValueError("invalid_duration")
    return (int(raw.lstrip("-")[:-3]) * 60 + int(raw[-2:])) * (-1 if raw.startswith("-") else 1)


def _quantities(words, *, monthly=False):
    """Daily columns are optional, but each used once and ruled by its heading."""
    amounts = [0] * len(_DAILY)
    prev = int(monthly) - 1
    for w in words:
        j = next((i for i, x in enumerate(_DAILY) if abs(w["x1"] - x) <= .1), -1)
        if j <= prev:
            raise ValueError("invalid_column")
        prev = j
        token = w["text"]
        if j == 4 and re.fullmatch(r"[0-9]{1,2}", token):
            amounts[j] = int(token)
        elif j < 4 and token.startswith("-") == (j == 3):
            amounts[j] = _amount(token)
        else:
            raise ValueError("invalid_sign")
    return amounts


def _calendar(rows, days, right, anchored):
    """Every printed clock is independently anchored. Only a fixed short suffix can follow."""
    sums = [0] * len(_DAILY)
    for i, (_, offset) in days.items():
        row = rows[i][offset:]
        body = [w for w in row if w["x0"] < right]
        if len(body) % 2 or body and (abs(body[0]["x0"] - 36) > .1 or body[-1]["x1"] > right):
            raise ValueError("invalid_row")
        for j in range(0, len(body), 2):
            clock, tail = body[j:j+2]
            gap = 3.8 if "-" in clock["text"] else 11.
            width = (20.2 if clock["text"].startswith("E") else 21.4) + (14.7 if "-" in clock["text"] else 0)
            if abs(clock["x1"] - clock["x0"] - width) > .1 or abs(tail["x1"] - tail["x0"] - 10.6) > .1:
                raise ValueError("invalid_width")
            if (not re.fullmatch(r"[EU][0-9]{4}(?:-[0-9]{3})?", clock["text"])
                    or clock["word_index"] not in anchored or tail["word_index"] in anchored
                    or not re.fullmatch(r"-[0-9]{2}", tail["text"])
                    or abs(tail["x0"] - clock["x1"] - gap) > .2
                    or j and abs(clock["x0"] - body[j-1]["x1"] - 1.85) > .1):
                raise ValueError("invalid_annotation")
        reason = _line([w for w in row if right <= w["x0"] and w["x1"] <= 438])
        if reason not in ("", "GG:FERIE", "GG:FESTIVITA' SOPPRESSE"):
            raise ValueError("ambiguous_justification")
        amounts = _quantities([w for w in row if w["x1"] > 438])
        sums = [a + b for a, b in zip(sums, amounts)]
    return sums


def _summary(rows, daily):
    total, balance, overtime, bonus = rows
    if (_quantities(total, monthly=True)[1:] != daily[1:]
            or not re.fullmatch(
                rf"Dovuto contrattuale {_HOURS} Ore rese {_HOURS} Ore lavorate {_HOURS} "
                rf"Saldo mese -?{_HOURS} Saldo al mese prec\. -?{_HOURS} Saldo complessivo -?{_HOURS}",
                _line(balance))):
        return False
    values = [balance[j] for j in (2, 5, 8, 11, 16, 19)]
    if not _aligned(values, (122.4, 199.2, 281.6, 358.4, 468.8, 577.6)):
        return False
    due, done, _, delta, old, net = (_amount(w["text"]) for w in values)
    if (due != daily[0] or done != daily[1] or done - due != delta
            or delta != daily[2] + daily[3] or delta + old != net):
        return False
    if not re.fullmatch(
            rf"Buoni pasto [0-9] Str liquidato nel mese {_HOURS} Str liquidato nell'anno {_HOURS}",
            _line(overtime)) or not _aligned([overtime[j] for j in (2, 7, 11)], (76.8, 252.8, 368.)):
        return False
    if not re.fullmatch(
            rf"Ind\. festive: ore \(num\.\) (?:[0-9]|{_HOURS} \([0-9]\)) r id o t t e [0-9] "
            rf"Ind\.nott\.ore {_HOURS} Tur\.rep\.(?: <SI>:)? H\.mag\.10% Ind\. presenza"
            r"(?: (?:INDTU|IPREA|305|308A|304A|2TU|3TU|TIBS)\([0-9],[0-9]{2}\)=[0-9]{1,2},[0-9]{2}){1,2}",
            _line(bonus)):
        return False
    nums = [w for w in bonus if w["x0"] < 280 and re.search("[0-9]", w["text"])]
    return _aligned(nums, ((130.06,) if len(nums) == 4 else ()) + (140.8, 180.8, 254.4))


def _ledger(rows):
    if not rows:
        return False
    if _line(rows[0]) == _PAID:
        if len(rows) < 3 or _line(rows[1][:-6]) not in _TYPES:
            return False
        amounts = rows[1][-6:]
        if not _aligned(amounts, (238., 260., 282., 303.9, 420., 486.4), "x0"):
            return False
        values = [_amount(w["text"]) for w in amounts]
        if min(values) < 0 or sum(values[:4]) != values[4]:
            return False
        rows = rows[2:]
    if len(rows[0]) != 12 or _line(rows[0]) != _LEAVE or not _aligned(
            [rows[0][j] for j in (1, 3, 4, 5, 7, 9, 10, 11)], _LEAVE_COLS, "x0"):
        return False
    seen = set()
    for row in rows[1:]:
        label = _line(row[:-8])
        if (label not in _LABELS or label in seen or not _aligned(row[-8:], _LEAVE_COLS, "x0")
                or not _aligned(row[:1], (12.8,), "x0") or not _aligned(row[2:3], (55.2,), "x0")):
            return False
        seen.add(label)
        fields = [w["text"] for w in row[-8:]]
        if row[1]["text"] == "(H)":
            values = list(map(_amount, fields))
        elif all(re.fullmatch(r"[0-9]{1,2}", t) for t in fields):
            values = list(map(int, fields))
        else:
            return False
        month, a, b, x, y, u, v, total = values
        if min(values) < 0 or month > x + y or (a - x, b - y, u + v) != (u, v, total):
            return False
    return {"A-01 (G) FERIE", "PB36 (H) Permesso breve da recuperare 36 ore anno",
            "VMH (H) VISITA MEDICA AD ORE"} <= seen and any(t.startswith("E-52*") for t in seen)


def balance_rows(rows, start, days, band, anchored):
    """Recognize the complete ledger. Any discrepancy preserves the original veto."""
    last = max(days)
    if (_line(rows[start]) != _HEAD or len(rows[start]) != 7
            or not _aligned(rows[start], (18.9, 72.8, 303.6, 461.6, 490.4, 552., 580.8))
            or any(w["word_index"] in anchored for w in rows[start])
            or len(days) != last - start or len(rows) < last + 10
            or band != (0, rows[start][2]["x0"], []) or abs(band[1] - 263.2) > .1):
        return set()
    for i in range(start, len(rows)):
        row = rows[i]
        if (any(len(w["text"].split()) != 1 or i > last and w["word_index"] in anchored for w in row)
                or max(w["y0"] for w in row) >= min(w["y1"] for w in row)
                or i > start and min(w["y0"] for w in row) <= max(w["y1"] for w in rows[i-1])
                or i != last+4 and any(a["x1"] > b["x0"] for a, b in zip(row, row[1:]))):
            return set()
    try:
        daily = _calendar(rows, days, band[1], anchored)
        if _summary(rows[last+1:last+5], daily) and _ledger(rows[last+5:]):
            return set(range(last+1, len(rows)))
    except ValueError:
        pass
    return set()
