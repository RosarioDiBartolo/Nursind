"""Supplemental printed dates for tables with a missing or bordered day heading."""
from collections import Counter
from datetime import date
import re
from statistics import median

from core.parsing import calendar_dow, infer_year_month_from_text
from .punch_columns import compact_clock


def _literal_pair(words, left, right):
    if len(words) < 3:
        return False
    day, entry, exit_, *rest = words
    if not (day["x1"] < left <= entry["x0"] < entry["x1"] < exit_["x0"] < exit_["x1"] < right):
        return False
    if any(w["x0"] < right or re.match(r"[EU]\d", w["text"], re.I) for w in rest):
        return False
    for word, kind in ((entry, "E"), (exit_, "U")):
        raw = word["text"]
        if not (re.fullmatch(kind + r"[0-9]{4}", raw) and int(raw[1:3]) < 24
                and compact_clock(raw[1:]) and word["y0"] < day["y1"] and day["y0"] < word["y1"]):
            return False
    return True


def table_body(lines):
    """Bound the headerless day lane without using row numbers or row pitch."""
    heads = [i for i, line in enumerate(lines) if line.words
             and line.words[0]["text"].casefold() == "timbrature"]
    if len(heads) != 1:
        return range(0)
    head, = heads
    header = lines[head].words
    stop = next((i for i in range(head+1, len(lines))
                 if re.match(r"^\s*(?:ore di turno totali|totali|riepilogo)\b", lines[i].text, re.I)), None)
    if stop is None or len(header) < 2:
        return range(0)
    return range(head+1, stop)


def numeric_pairs(lines, period):
    """Treat duplicates, including decorated numbers, only as vetoes."""
    body = table_body(lines)
    if not body:
        return {}
    head = body.start - 1
    header = lines[head].words
    titles = [line for line in lines if re.search(r"\bmese\b", line.text, re.I)
              and all(infer_year_month_from_text(line.text))]
    if (len(titles) != 1 or titles[0] not in lines[:head]
            or infer_year_month_from_text(titles[0].text) != period):
        return {}
    left, right = header[0]["x0"] - 2, header[1]["x0"]
    counts = Counter()
    cells = []
    for i in body:
        lane = [w for w in lines[i].words if w["x0"] < left]
        for digits in re.findall(r"[0-9]+", "".join(w["text"] for w in lane)):
            if len(digits) <= 2:
                counts[int(digits)] += 1
        if len(lane) != 1 or not re.fullmatch(r"[0-9]{2}", lane[0]["text"]):
            continue
        w = lane[0]
        if not (0 <= w["x0"] < w["x1"] < left and header[0]["y1"] < w["y0"] < w["y1"]):
            continue
        try:
            cells.append((i, date(*period, int(w["text"])).day, w))
        except ValueError:
            continue
    unique = [(i, n, w) for i, n, w in cells if counts[n] == 1]
    if len(unique) < 3:
        return {}
    width = median(w["x1"] - w["x0"] for _, _, w in unique)
    xs = [w["x0"] for _, _, w in unique]
    if max(xs) - min(xs) > width:
        return {}
    for (_, a, first), (_, b, second) in zip(unique, unique[1:]):
        if a >= b or first["y1"] >= second["y0"]:
            return {}
    return {i: (n, "") for i, n, _ in unique if _literal_pair(lines[i].words, left, right)}


def bordered_days(lines, period, daily_table_header, summary_line):
    """An isolated i can occupy the same narrow outer lane as repeated bars."""
    heads = [i for i, line in enumerate(lines) if daily_table_header(line.text)
             and [w["text"] for w in line.words[:2]] == ["|", "Data"]]
    if len(heads) != 1:
        return {}
    head, = heads
    bar, label = lines[head].words[:2]
    width = bar["x1"] - bar["x0"]
    if not 0 < width < (label["x0"] - bar["x1"]) / 3:
        return {}
    days = {}
    supports = 0
    for i in range(head+1, len(lines)):
        line = lines[i]
        if summary_line(line.text.lstrip("| ")) or daily_table_header(line.text):
            break
        if len(line.words) < 3:
            continue
        mark, number, weekday = line.words[:3]
        if not (mark["text"] in ("|", "i") and abs(mark["x0"] - bar["x0"]) <= width
                and 0 < mark["x1"] - mark["x0"] <= 2 * width
                and mark["x1"] < number["x0"] < number["x1"] <= weekday["x0"]
                and abs(number["x0"] - label["x0"]) <= (number["x1"] - number["x0"]) / 2
                and re.fullmatch(r"[0-9]{1,2}", number["text"])
                and re.fullmatch(r"(?:lune|marte|mercole|giove|vener)d[iì]|sabato|domenica",
                                 weekday["text"], re.I)):
            continue
        try:
            value = date(*period, int(number["text"]))
        except ValueError:
            return {}
        if calendar_dow(value) != weekday["text"][:2].upper():
            return {}
        days[i] = value.day, calendar_dow(value)
        supports += mark["text"] == "|"
    sequence = [day for day, _ in days.values()]
    return days if supports >= 2 and sequence == sorted(set(sequence)) else {}


def compact_pair_rows(lines, daily):
    """Distinguish two signed clocks from numbered labels on already dated OCR rows."""
    heads = [(i, j) for i, line in enumerate(lines) for j in range(min(2, len(line.words)))
             if [w["text"].lower() for w in line.words[j:j+2]] == ["timbrature", "giustificativi"]]
    if len(heads) != 1:
        return set()
    head, offset = heads[0]
    punch, accounting = lines[head].words[offset:offset+2]
    if offset and not re.fullmatch(r"[^a-zA-Z0-9]*[a-zA-Z]{1,2}", lines[head].words[0]["text"]):
        return set()
    titles = [(i, line) for i, line in enumerate(lines)
              if all(infer_year_month_from_text(line.text)) or re.search(r"rilevazione del mese", line.text, re.I)]
    if len(titles) != 1 or titles[0][0] >= head:
        return set()
    title = titles[0][1]
    if (not re.fullmatch(r"rilevazione del mese di [a-z]+ 20[0-9]{2}", title.text.strip(), re.I)
            or title.text.split() != [w["text"] for w in title.words]
            or not all(infer_year_month_from_text(title.text))
            or not _confident((*title.words, punch, accounting))):
        return set()
    period = infer_year_month_from_text(title.text)
    left, right = punch["x0"] - 2, accounting["x0"]
    stop = next((i for i in range(head + 1, len(lines))
                 if re.search(r"\b(?:saldo mese|saldo mensile|ferie|totali|riepilogo)\b", lines[i].text, re.I)), None)
    if stop is None or punch["x1"] >= right or not (punch["y0"] < accounting["y1"] and accounting["y0"] < punch["y1"]):
        return set()
    cells, counts = [], Counter()
    for line in lines[head+1:stop]:
        lane = [w for w in line.words if w["x0"] < left]
        for digits in re.findall(r"[0-9]+", "".join(w["text"] for w in lane)):
            if len(digits) <= 2:
                counts[int(digits)] += 1
        if not lane or len(lane) > 2 or not re.fullmatch("[0-9]{2}", lane[-1]["text"]):
            continue
        word = lane[-1]
        if word["x1"] >= left or not 0 <= word["x0"] < word["x1"]:
            continue
        try:
            day = date(*period, int(word["text"]))
        except ValueError:
            continue
        cells.append((line, lane, day))
    unique = [(line, lane, d) for line, lane, d in cells if counts[d.day] == 1]
    if len(unique) < 3 or any(a >= b or x[-1]["y1"] >= y[-1]["y0"]
                              for (_, x, a), (_, y, b) in zip(unique, unique[1:])):
        return set()
    width = median(lane[-1]["x1"] - lane[-1]["x0"] for _, lane, _ in unique)
    xs = [lane[-1]["x0"] for _, lane, _ in unique]
    if max(xs) - min(xs) > width:
        return set()
    accepted = set()
    for line, lane, day in unique:
        dow = calendar_dow(day)
        if daily.get(id(line)) != (day.day, dow, None):
            continue
        if len(lane) == 2 and (lane[0]["text"].lstrip(".").upper() not in {dow, dow[-1]}
                               or lane[0]["x0"] >= lane[1]["x0"]):
            continue
        row = line.words[len(lane)-1:]
        if (row[0] is lane[-1] and row[0]["y0"] > punch["y1"]
                and _literal_pair(row, left, right) and _confident(row[:3])
                and not any(re.search(r"(?<![A-Z])[EU](?:\d|\W|$)|\b(?:entrata|uscita|ingresso)\b",
                                      w["text"], re.I) for w in row[3:])):
            accepted.add(id(line))
    return accepted if len(accepted) >= 2 else set()


def _confident(words):
    return all(isinstance(w.get("confidence"), (int, float)) and 90 <= w["confidence"] <= 100 for w in words)
