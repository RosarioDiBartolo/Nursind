"""Literal monthly accounting fields outside a bound native attendance table."""

from datetime import datetime
import re


_HEAD = re.compile(
    r"ferie spettant fruito decurtat residuo "
    r"(totalizzazione mese progr\.|straordinario diu nof nef tot) "
    r"riepilogo totalizzatori mese progr\. mensile"
)
_DURATION = r"[0-9]{1,3}:[0-5][0-9]"
_LEAVE = re.compile(
    rf"congedo ordinario (?:[0-9]{{1,2}}\.[0-9] ){{2,3}}(pd ore|straord pagato)"
    rf"((?: {_DURATION}){{0,4}}) \+ residuo ore anni precedenti(?: {_DURATION})? saldo comparto - stampa"
)
_SHIFT = re.compile(
    r"orari pd: [0-9]{3} - orario: [0-9]{3}\((?:[01][0-9]|2[0-3])\.[0-5][0-9] "
    r"(?:[01][0-9]|2[0-3])\.[0-5][0-9](?: comparto)? \([0-9]{3}\)\)"
)
_CODE = re.compile(r"[0-9]{4} [a-zàèéìòù][a-zàèéìòù/ ',.()-]*(?:[0-9]{1,3}[a-zàèéìòù/ ',.()-]*)?")


def _aligned(row):
    return (max(w["y0"] for w in row) < min(w["y1"] for w in row)
            and all(a["x1"] <= b["x0"] for a, b in zip(row, row[1:])))


def _text(row):
    return " ".join(w["text"].lower() for w in row)


def _stamp(row):
    if (len(row) != 10 or _text(row[:5]) != "ultimo calcolo effettuato il giorno"
            or not all(re.fullmatch(_DURATION, w["text"]) for w in row[7:])):
        return False
    try:
        datetime.strptime(_text(row[5:7]), "%d/%m/%Y %H:%M:%S")
    except ValueError:
        return False
    return True


def _totals(header, values):
    """Check distinct right-aligned columns. Paid components must sum to the total."""
    if not values:
        return True
    if not header or not all(re.fullmatch(_DURATION, w["text"]) for w in values):
        return False
    positions = []
    for value in values:
        matches = [i for i, col in enumerate(header)
                   if 0 <= value["x1"] - col["x1"] <= value["y1"] - value["y0"]]
        if len(matches) != 1:
            return False
        positions.append(matches[0])
    if positions != sorted(set(positions)) or positions[-1] != len(header) - 1:
        return False
    if len(header) == 2:
        return True  # Monthly and progressive PD are separate quantities.
    minutes = [int(w["text"][:-3]) * 60 + int(w["text"][-2:]) for w in values]
    return len(minutes) > 1 and sum(minutes[:-1]) == minutes[-1]


def _codes(text):
    if (not text.startswith("causali: ") or re.search(r"\b(?:[eu]|entrata|uscita|ingresso)\b", text)
            or re.search(r"(?<![\d.])[0-9]{3}(?!\d)", text)):
        return False
    fields = text[9:].rstrip(";").split("; ")
    coded = [field for field in fields if re.search(r"\d", field)]
    return len(coded) >= 2 and fields[:len(coded)] == coded and all(_CODE.fullmatch(x) for x in coded)


def _unclassified(row, band, residual):
    """Also veto HMM and isolated direction words not covered by the cell parser."""
    for w in row:
        if w["x0"] >= band[1] or w["x1"] <= band[0]:
            continue
        token = w["text"].strip()
        if re.fullmatch(r"[EU]|entrata|uscita|ingresso", token, re.I):
            if token != "e" or row[0]["text"].lower() != "anomalie:":
                return True
        if re.search(r"\d{3}|\d[:.,]\d\d", token):
            # A count in the right-aligned residual column is not an implicit HMM.
            if not (re.fullmatch(r"[0-9]{3}", token)
                    and abs(w["x1"] - residual["x1"]) <= 1
                    and _text(row[:2]) in {"ind art", "terapia sub"}):
                return True
    return False


def accounting_rows(rows, last, band, anchored):
    """Return only verified non-punch lines following the closing calculation stamp."""
    start = last + 2
    if not band[2] or start + 1 >= len(rows) or not _stamp(rows[last+1]):
        return set()
    header = rows[start]
    if len(header) not in (13, 15) or not _HEAD.fullmatch(_text(header)):
        return set()
    first = rows[start+1]
    leave = _LEAVE.fullmatch(_text(first))
    if not leave or (leave[1] == "pd ore") != (len(header) == 13):
        return set()
    for row in rows[last+1:start+2]:
        if not _aligned(row) or any(len(w["text"].split()) != 1 for w in row):
            return set()
    if any(max(w["y1"] for w in a) >= min(w["y0"] for w in b)
           for a, b in zip(rows[last:start+1], rows[last+1:start+2])):
        return set()
    if any(w["word_index"] in anchored for row in rows[last+1:] for w in row):
        return set()
    plus = next((i for i, w in enumerate(first) if w["text"] == "+"), None)
    if plus is None:
        return set()
    totals = first[plus-len(leave[2].split()):plus]
    if not _totals(header[6:-5], totals):
        return set()
    valid = {start+1}
    paid = []
    seen = set()
    for i, row in enumerate(rows[start+2:], start+2):
        text = _text(row)
        labels = [j for j in range(len(row)-4)
                  if _text(row[j:j+5]) == "straordinario diu nof nef tot"]
        if labels:
            if len(labels) != 1 or paid or len(header) != 13:
                return set()
            j, = labels
            paid = row[j+1:j+5]
            if not _aligned(paid):
                return set()
        role = text.partition(" ")[0]
        if role in {"straord", "reperibilità"}:
            match = (_text(row[:2]) in {"straord pagato", "reperibilità pagata"}
                     and _totals(paid, row[2:]))
        else:
            match = _SHIFT.fullmatch(text) or _codes(text)
        if match and _aligned(row):
            if role in seen:
                return set()
            seen.add(role)
            valid.add(i)
        elif _unclassified(row, band, header[4]):
            return set()
    return valid
