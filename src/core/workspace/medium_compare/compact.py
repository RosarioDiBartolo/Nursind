"""Optional position diagnostics for compact clocks. Never change parser or campaign output."""
from collections import Counter
from datetime import date
import logging
import re

from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation
from .alignment import _inside, _rotate, _unique, _words
from .comparison import _locations
from .occurrences import _reader
from .snapshots import snapshot


logger = logging.getLogger(__name__)
_COMPACT = re.compile(r"([EU]?)([0-9]{2})([0-9]{2})")
_OTHER = re.compile(r"TOTALE\.?|TOTALI|TOTC|MENSA[12]?|GIUSTIFICATIVI|GIUSTIF\.|ASSENZE|CODIC[EI]|CAUSALI|SALDO|DOVUT[EOI]")


def _token(text):
    match = _COMPACT.fullmatch(text.strip().upper())
    if not match:
        return None
    prefix, hh, mm = match.groups()
    if (hh > "23" or mm > "59") and (hh, mm) != ("24", "00"):
        return None
    return hh + ":" + mm, prefix or None


def _scan(layout, observations):
    """Determine unique positions with and without the extra tokens before comparing values."""
    width, height = layout["width"], layout["height"]
    normal = dict(_words(layout))
    compact, headers = {}, []
    for word in layout["words"]:
        text = word["text"].strip().upper()
        box = word["x0"]/width, word["y0"]/height, word["x1"]/width, word["y1"]/height
        if _OTHER.fullmatch(text):
            headers.append(box)
        clock = _token(text)
        if clock:
            compact[word["word_index"]] = (*clock, box, False)
    merged = normal | compact
    edges = []
    for i, observation in enumerate(observations):
        box = _rotate(observation.get("bbox"), layout.get("rotation_ccw", 0))
        if box:
            edges.extend((i, j) for j, (_, _, other, _) in merged.items()
                         if _inside(box, other) and _inside(other, box))
    old = _unique([(i, j) for i, j in edges if j in normal])
    new = _unique(edges)
    blocked = {j for j, (_, _, box, _) in merged.items()
               if any(top[3] < box[1] and top[0] <= (box[0]+box[2])/2 <= top[2] for top in headers)}
    losses = sum(new.get(i) != j for i, j in old.items())
    linked = {i: (*merged[j], j, j in compact, j in blocked) for i, j in new.items()}
    return linked, losses, len(blocked.intersection(compact))


def _witness(parsed, reader, link, event):
    if link is None:
        return None
    stamp, direction, box, ambiguous, index, compact, blocked = link
    day, kind, clock = event
    printed = date.fromisoformat(day)
    witness = reader(box)
    month = (parsed["year"], parsed["month"]) == (printed.year, printed.month)
    status = "unknown"
    if witness and witness.get("date"):
        status = "same" if day == witness["date"] else "different"
    elif witness and parsed["period_source"] == "text" and month:
        status = "same" if printed.day == witness["day"] else "different"
    return dict(word_index=index, clock=stamp, direction=direction, compact=compact, excluded_column=blocked,
                same_clock=clock == stamp, same_direction=not ambiguous and direction == kind,
                day_evidence=witness, day_status=status, period=parsed["period_source"], same_month=month,
                parser_hits=sum(tuple(v) == event for v in parsed["events"]))


def _count(pair, original, totals):
    extra = [v for v in pair if v and v["compact"]]
    same = [v for v in extra if v["same_clock"]]
    ordinary = any((original[name] or {}).get("same_time") for name in ("historical", "medium"))
    totals["affected"] += 1
    totals["matching"] += bool(same)
    totals["additional_positions"] += bool(same and not ordinary)
    totals["signed_matching"] += any(v["same_direction"] for v in same)
    totals["conflicting"] += len(same) != len(extra)
    totals["both_disagree"] += bool(all(pair) and not any(v["same_clock"] for v in pair)
                                      and pair[0]["clock"] == pair[1]["clock"])
    totals["both_signed_dated"] += all(v and not v["excluded_column"] and v["same_clock"]
                                       and v["same_direction"] and v["day_status"] == "same" for v in pair)
    for name, value in zip(("historical", "medium"), pair):
        if value and value["compact"]:
            totals[name+"_compact"] += 1
            totals[name+"_matching"] += value["same_clock"]
            totals[name+"_signed"] += bool(value["direction"])
            totals[name+"_excluded_column"] += value["excluded_column"]


def _page(source, key, page, totals):
    if page["prior_study"] or any(e["origin"] == "manual_integration" for e in page["ready"]):
        return None
    slot = source.reference(key, previous=True)
    if not slot:
        return None
    row, ref, effective = slot
    if row["prior_study"] or effective["history_scope"] != "reviewed" or effective["review_status"] != "ok":
        return None
    if source.db.execute("SELECT 1 FROM canonical_review_history WHERE lot=? AND ref=?", ref).fetchone():
        return None
    if fingerprint(ref) != page["source_ref"]:
        raise ValueError("compact_reference_changed")
    _, old = source.historical(ref)
    new, digest = source.receipt(row, old)
    ready, observations = source.active(ref)
    if (digest != page["receipt_sha256"] or len(page["ready"]) != len(ready)
            or ready != {e["id"]: tuple(e["value"]) for e in page["ready"]}
            or fingerprint(_locations(observations, ready, old, new)[0]) != fingerprint(page["observations"])):
        raise ValueError("compact_evidence_changed")
    sides = []
    for name, layout in (("historical", old), ("medium", new)):
        links, loss, blocked = _scan(layout, observations)
        totals[name+"_lost_links"] += loss
        totals[name+"_column_controls"] += blocked
        parsed = page[name]
        sides.append((parsed, _reader(layout, parsed), links))
    rows = []
    for i, item in enumerate(page["observations"]):
        event_id = item["event_id"]
        if event_id is None or not any(i in links and links[i][-2] for _, _, links in sides):
            continue
        pair = [_witness(parsed, reader, links.get(i), ready[event_id]) for parsed, reader, links in sides]
        _count(pair, item, totals)
        rows.append(dict(event_id=event_id, observation_sha256=item["observation_sha256"],
                         historical=pair[0], medium=pair[1]))
    return rows


def diagnose_compact(*, report, expected_digest, workspace, medium, archive, expected_revision=6122):
    """Consume only a sealed detailed report. A lexical match cannot attest a punch."""
    pages = report["pages"]
    header = {k: v for k, v in report.items() if k not in ("digest", "pages")}
    if (not 1 <= len(pages) <= 32 or len(pages) != report["total"] or report["status"] != "ok"
            or report["revision"] != expected_revision or report["use"] != "complementary_only"
            or report["digest"] != expected_digest or fingerprint([header, pages]) != expected_digest):
        raise ValueError("compact_comparison_changed")
    output, totals = {}, Counter()
    logger.info("Medium | orari HHMM, revisione %d, %d pagine", expected_revision, len(pages))
    with progress_operation("Medium | riscontro posizioni HHMM", total=len(pages), interval=11) as op:
        op.set_activity("controllo delle fonti ammesse")
        with snapshot(workspace, medium, archive, expected_revision) as source:
            for key, page in sorted(pages.items()):
                rows = _page(source, key, page, totals)
                if rows is None:
                    totals["excluded_pages"] += 1
                else:
                    output[key] = rows
                op.advance()
        op.finish(details=f"pagine={len(output)}, escluse={totals['excluded_pages']}, "
                          f"ID={totals['affected']}, conflitti={totals['conflicting']}, errori=0, solo RAM")
    result = dict(summary=dict(totals), pages=output, source=expected_digest, use="diagnostic_only")
    result["digest"] = fingerprint(result)
    return result
