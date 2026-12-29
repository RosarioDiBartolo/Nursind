"""Distinguish a printed, coded justification from a missing punch."""
import re


_CODE = re.compile(r"\(\d{2,5}\)")
_LABEL = re.compile(r"[A-Za-zÀ-ÿ.]+-?")
_DAY = re.compile(r"(?:0?[1-9]|[12]\d|3[01])")


def _description(tokens):
    # No standalone clock, E/U marker, split clock or OCR-like numeric word.
    if not tokens or not any(re.fullmatch(r"[A-Za-zÀ-ÿ.]{3,}(?:-|\d{1,2})?", t) for t in tokens):
        return False
    for i, token in enumerate(tokens):
        if token.upper() in ("E", "U") or re.match(r"^[EU]\d", token, re.I):
            return False
        if _LABEL.fullmatch(token) or token == "-":
            continue
        if re.fullmatch(r"\d-\d|\d{1,3}%|[A-Za-z.]{3,}\d{1,2}|[A-Za-z]\.\d", token):
            continue
        # A numeric reference after a textual abbreviation. A plausible
        # compact time (including 24:00) must remain visible for inspection.
        if i and re.fullmatch(r"[A-Za-z]{1,3}", tokens[i-1]):
            if re.fullmatch(r"\d{2}", token) and len(tokens[i-1]) > 1:
                continue
            if re.fullmatch(r"\d[6-9]\d", token):
                continue
        if i and re.fullmatch(r"[A-Za-z]\d\d", token) and re.fullmatch(r"[A-Za-z.]{3,}\d\d", tokens[i-1]):
            continue
        return False
    return True


def _coded_cells(layout):
    words = {w["word_index"]: w for w in layout["words"]}
    headers = [w for w in words.values() if w["text"].casefold() == "timbrature"]
    if len(headers) != 1:
        return {}
    title = headers[0]
    header = sorted((w for w in words.values() if w["line_id"] == title["line_id"]),
                    key=lambda w: w["x0"])
    i = header.index(title)
    if not i or i+1 == len(header) or header[i-1]["text"].casefold() != "giorno":
        return {}
    left, right = header[i-1]["x1"], header[i+1]["x0"]
    if not left < title["x0"] < title["x1"] < right:
        return {}
    cells = {}
    for line in layout["lines"]:
        row = sorted((words[k] for k in line["word_indices"]), key=lambda w: w["x0"])
        if len(row) < 4 or row[0]["y0"] <= title["y1"] or not _DAY.fullmatch(row[1]["text"]):
            continue
        if row[1]["x0"] >= left or row[1]["x1"] >= row[2]["x0"]:
            continue
        cell = [w for w in row[2:] if w["x0"] < right]
        if not cell or cell[0]["x0"] < left or cell[-1]["x1"] > right:
            continue
        if _CODE.fullmatch(cell[-1]["text"]) and _description([w["text"] for w in cell[:-1]]):
            cells[line["line_id"]] = {w["word_index"]: w["text"] for w in cell}
    return cells


def retain_suspicions(page, gaps):
    """Only inferred lanes can mistake a whole coded description for a punch."""
    cells = None
    retained = []
    for gap in gaps:
        proof = gap.get("geometry_evidence", {})
        candidate = proof.get("candidate", {})
        evidence = candidate.get("evidence", {})
        indices = candidate.get("word_indices")
        disposition = proof.get("disposition", {})
        if (gap.get("diagnostic_only") and gap.get("reason") == "suspected_unrecognized_punch"
                and evidence.get("lane", {}).get("kind") == "repeated_explicit_lane"
                and not evidence.get("nearby_same_row_punches") and not evidence.get("correlated_uncertainty")
                and not candidate.get("possible_clock_cores") and not candidate.get("possible_direction")
                and not any(disposition.get(k) for k in ("possible_value_ids", "event_ids", "existing_gap_ids"))
                and indices):
            if cells is None:
                cells = _coded_cells(page["integration_context"]["spatial_context"])
            cell = cells.get(candidate["line_id"], {})
            if all(k in cell for k in indices) and " ".join(cell[k] for k in indices) == candidate["text"]:
                continue
        retained.append(gap)
    return retained
