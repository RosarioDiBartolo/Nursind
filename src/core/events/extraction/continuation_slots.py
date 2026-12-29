"""Audit continuation events against literal signs and observed header positions."""

from .parsers.explicit_punches import explicit_signals


def _span(event):
    start, end = event.source_word_start, event.source_word_end
    if start is None or end is None:
        return ()
    return event.line.words[start : end + 1]


def verify_positions(row, headers):
    # Keep every physical label, even if no word starts there. 'Use' is ambiguous.
    cells = []
    for h in headers:
        hits = [w["word_index"] for w in row.line.words if abs(w["x0"] - h["box"][0]) <= 3]
        cells.append(
            dict(
                header=h["index"],
                direction={"ent": "E", "usc": "U"}.get(h["raw"].lower()),
                indices=hits,
            )
        )
    signed = []
    for sign in explicit_signals(row.line, row.day, row.dow):
        words = _span(sign)
        if words and "".join(w["text"] for w in words) == sign.event_kind + sign.event_time_hhmm:
            signed.append((sign, {w["word_index"] for w in words}, words[0]["word_index"]))
    for sign, _, first in signed:
        if any(
            first in c["indices"] and c["direction"] not in (None, sign.event_kind) for c in cells
        ):
            return None
    witnesses = []
    used = set()
    for event in row.events:
        indices = {w["word_index"] for w in _span(event)}
        matches = [s for s in signed if s[1] & indices]
        if len(matches) == 1:
            sign, indices, first = matches[0]
            if (sign.event_kind, sign.event_time_hhmm) != (event.event_kind, event.event_time_hhmm):
                return None
            method = "explicit"
        elif not matches and len(indices) == 1 and _span(event)[0]["text"] == event.event_time_hhmm:
            first = next(iter(indices))
            method = "observed_label"
        else:
            return None
        slots = [i for i, c in enumerate(cells, 1) if first in c["indices"]]
        if len(slots) > 1 or used & indices or (not slots and method != "explicit"):
            return None
        if slots:
            cell = cells[slots[0] - 1]
            if cell["direction"] not in (None, event.event_kind) or set(cell["indices"]) - indices:
                return None
            if method != "explicit" and not cell["direction"]:
                return None
        used.update(indices)
        witnesses.append(
            dict(
                indices=sorted(indices),
                position=slots[0] if slots else None,
                direction=event.event_kind,
                method=method,
            )
        )
    return dict(line=row.line.line_id, cells=cells, events=witnesses)
