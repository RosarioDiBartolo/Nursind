"""Check discordant position links against printed day columns. No point is ever moved."""
from collections import Counter
from datetime import date
import logging
import re
from statistics import median

from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation
from .comparison import _locations
from .snapshots import snapshot

logger = logging.getLogger(__name__)
_DAY = re.compile(r"(?:LUN|MAR|MER|GIO|VEN|SAB|DOM)?\s*(0?[1-9]|[12]\d|3[01])")


def _labels(layout):
    """Day tokens in the left margin, independent of punch values or AI boxes."""
    for word in layout["words"]:
        label = _DAY.fullmatch(word["text"].strip().upper())
        if not label:
            continue
        x = (word["x0"] + word["x1"]) / (2 * layout["width"])
        y = (word["y0"] + word["y1"]) / (2 * layout["height"])
        if 0 <= x < .12 and 0 <= y <= 1:
            yield int(label[1]), x, y, word["word_index"]


def _day(labels, box):
    """Require one printed day corroborated by six nearby, regularly spaced distinct days."""
    x0, y0, _, y1 = box
    center = (y0 + y1) / 2
    hits = [t for t in labels if t[1] < x0 and abs(t[2] - center) <= .004]
    if len(hits) != 1:
        return None
    d, x, y, word = hits[0]
    nearby = [(day, pos) for day, left, pos, _ in labels
              if 0 < abs(day-d) <= 10 and abs(left-x) <= .035 and (day-d)*(pos-y) > 0]
    if len(nearby) < 6:
        return None
    step = median((pos-y)/(day-d) for day, pos in nearby)
    support = [(day, pos) for day, pos in nearby if abs(pos-y-step*(day-d)) <= .25*step]
    if (len(support) < 6 or not .007 <= step <= .05 or abs(y-center) > .35*step
            or len(set(day for day, _ in support)) != len(support)
            or not any(abs(day-d) == 1 for day, _ in support)):
        return None
    return dict(day=d, word_index=word, supporting_days=len(support))


def _discordant(item):
    h, m = item["historical"] or {}, item["medium"] or {}
    return (item["event_id"] is not None and h.get("same_time") is False
            and m.get("same_time") is False and h["clock"] == m["clock"])


def _period(page, printed):
    return all(r["period_source"] == "text" and (r["year"], r["month"]) == (printed.year, printed.month)
               for r in (page["historical"], page["medium"]))


def _movement(layout, box):
    """Dates carried by movements must be written on their own row in the same column."""
    column = []
    for word in layout["words"]:
        match = re.fullmatch(r"(\d{1,2})/(\d{1,2})/(20\d\d)", word["text"].strip())
        if not match or word["x1"] / layout["width"] >= box[0]:
            continue
        try:
            stamp = date(int(match[3]), int(match[2]), int(match[1]))
        except ValueError:
            continue
        column.append((stamp, word["x1"] / layout["width"],
                       (word["y0"]+word["y1"]) / (2*layout["height"]), word["word_index"]))
    hits = [t for t in column if abs(t[2] - (box[1]+box[3])/2) <= .004]
    if len(hits) != 1:
        return None
    stamp, x, y, word = hits[0]
    support = {d for d, right, center, _ in column if d != stamp and abs(x-right) <= .012
               and abs(center-y) > .008}
    if len(support) < 6:
        return None
    return dict(day=stamp.day, word_index=word, date=stamp.isoformat(), supporting_days=len(support))


def _marker(layout, link, parsed):
    """Keep row labels distinct from a printed E/U adjacent to this specific time."""
    if link["conflicting_markers"]:
        return None
    if link["direction"]:
        return dict(kind="same_word", word_index=link["word_index"], direction=link["direction"])
    words = layout["words"]
    token, = [w for w in words if w["word_index"] == link["word_index"]]
    if token.get("line_id") is None:
        return None
    row = sorted((w for w in words if w.get("line_id") == token["line_id"]
                  and abs(w["y0"]+w["y1"]-token["y0"]-token["y1"]) <= .008*layout["height"]),
                 key=lambda w: w["x0"])
    if parsed["period_source"] == "movement_dates":
        after = [w for w in row if w["x0"] > token["x1"]]
        labels = {"ENTRATA": "E", "USCITA": "U"}
        hits = [w for w in after if w["text"].strip().upper() in labels]
        if len(hits) == 1 and not any(re.search(r"\d[:.]\d", w["text"]) for w in after):
            word = hits[0]
            return dict(kind="row_label", word_index=word["word_index"],
                        direction=labels[word["text"].strip().upper()])
        return None
    i = row.index(token)
    if i:
        left = row[i-1]
        if (left["text"].strip().upper() in ("E", "U")
                and 0 <= token["x0"]-left["x1"] <= .012*layout["width"]):
            return dict(kind="prefix", word_index=left["word_index"], direction=left["text"].strip().upper())
    return None


def _check_link(item, event, page, labels, layouts):
    active_date, direction, clock = event["value"]
    printed = date.fromisoformat(active_date)
    h, m = item["historical"], item["medium"]
    witnesses = [table(link["box"]) for table, link in zip(labels, (h, m))]
    state = "unbound_day"
    if _period(page, printed) and all(witnesses) and witnesses[0]["day"] == witnesses[1]["day"]:
        state = "same_day" if printed.day == witnesses[0]["day"] else "different_day"
    if all(witnesses) and witnesses[0].get("date") and witnesses[0]["date"] == witnesses[1].get("date"):
        state = "same_day" if active_date == witnesses[0]["date"] else "different_day"
    candidate = (active_date, direction, h["clock"])
    counts = [Counter(map(tuple, r["events"])) for r in (page["historical"], page["medium"])]
    markers = [_marker(layout, link, parsed) for layout, link, parsed in
               zip(layouts, (h, m), (page["historical"], page["medium"]))]
    both = all(marker and marker["direction"] == direction for marker in markers)
    return dict(event_id=event["id"], origin=event["origin"], inferred=event["inferred"],
                observation=item["observation"], observation_sha256=item["observation_sha256"],
                active_day=printed.day, active_clock=clock, direction=direction, observed_clock=h["clock"],
                prior_study=page["prior_study"], status=state, days=witnesses,
                word_indices=[h["word_index"], m["word_index"]], markers=markers, both_marked=both,
                active_replayed=[c[tuple(event["value"])] for c in counts],
                candidate_replayed=[c[candidate] for c in counts] if state == "same_day" else None,
                existing_ids=(sorted(e["id"] for e in page["ready"] if tuple(e["value"]) == candidate)
                              if state == "same_day" else None))


def _reader(layout, parsed):
    if parsed["period_source"] == "movement_dates":
        return lambda box: _movement(layout, box)
    labels = list(_labels(layout))
    return lambda box: _day(labels, box)


def _inspect(source, key, page, items):
    if any(event["origin"] == "manual_integration" for event in page["ready"]):
        return None
    slot = source.reference(key)
    if not slot:
        raise ValueError("outside_comparison_scope")
    row, ref, effective = slot
    if (effective["history_scope"] != "reviewed" or effective["review_status"] != "ok"
            or source.db.execute("SELECT 1 FROM sources WHERE lot=? AND ref=? AND origin='manual'", ref).fetchone()
            or source.db.execute("SELECT 1 FROM canonical_review_history WHERE lot=? AND ref=?", ref).fetchone()):
        return None
    if fingerprint(ref) != page["source_ref"] or row["prior_study"] != page["prior_study"]:
        raise ValueError("reference_changed")
    _, old = source.historical(ref)
    new, digest = source.receipt(row, old)
    ready, observations = source.active(ref)
    if digest != page["receipt_sha256"] or ready != {e["id"]: tuple(e["value"]) for e in page["ready"]}:
        raise ValueError("evidence_changed")
    if fingerprint(_locations(observations, ready, old, new)[0]) != fingerprint(page["observations"]):
        raise ValueError("observations_changed")
    labels = [_reader(old, page["historical"]), _reader(new, page["medium"])]
    by_id = {event["id"]: event for event in page["ready"]}
    return [_check_link(item, by_id[item["event_id"]], page, labels, (old, new)) for item in items]


def diagnose_occurrences(*, report, expected_digest, workspace, medium, archive, expected_revision=6122):
    """Use only the exact detailed compare_batch report and an independently retained digest."""
    pages = report["pages"]
    header = {k: v for k, v in report.items() if k not in ("digest", "pages")}
    if (not 1 <= len(pages) <= 32 or len(pages) != report["total"] or report["status"] != "ok"
            or report["revision"] != expected_revision or report["use"] != "complementary_only"
            or report["digest"] != expected_digest or fingerprint([header, pages]) != expected_digest):
        raise ValueError("comparison_changed")
    output, counts = {}, Counter()
    logger.info("Medium | confronto di posizione su %d pagine, revisione %d", len(pages), expected_revision)
    with progress_operation("Medium | giorni delle occorrenze discordanti", total=len(pages), interval=11) as op:
        with snapshot(workspace, medium, archive, expected_revision) as source:
            for key, page in pages.items():
                items = [i for i in page["observations"] if _discordant(i)]
                if items:
                    rows = _inspect(source, key, page, items)
                    if rows is None:
                        counts["held"] += len(items)
                    else:
                        counts.update(r["status"] for r in rows)
                        output[key] = rows
                op.advance()
        op.finish(details=f"{len(pages)}/{len(pages)} (100%), scarti={sum(counts.values())}, "
                          f"sospesi={counts['held']}, errori=0, solo RAM")
    result = dict(summary=dict(counts), pages=output, source=expected_digest, use="diagnostic_only")
    result["digest"] = fingerprint(result)
    return result
