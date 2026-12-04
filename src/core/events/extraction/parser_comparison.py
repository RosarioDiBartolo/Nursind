"""Reconcile independent, page-scoped structural engines by source anchor."""
from collections import defaultdict, Counter
from dataclasses import replace
from .parsers.loader import load_parsers
from .parsers.router import page_document
from .models import ParsedRow

def _line(row):
    return (row.line.page_no or 1, row.line.line_id or row.line.line_no)

def _range(event):
    if event.source_word_start is not None:
        return ("word", event.source_word_start,
                event.source_word_end if event.source_word_end is not None else event.source_word_start)
    if event.match_start is not None:
        return ("char", event.match_start,
                max(event.match_start, (event.match_end or event.match_start+1)-1))
    return None

def _overlap(a, b):
    if a.match_start is not None and b.match_start is not None:
        return max(a.match_start, b.match_start) < min(a.match_end, b.match_end)
    ra, rb = _range(a), _range(b)
    if ra and rb and ra[0] == rb[0]:
        return max(ra[1], rb[1]) <= min(ra[2], rb[2])
    return False

def _signature(row, event):
    return (row.printed_date, event.day, event.day_offset, event.event_kind, event.event_time_hhmm)

def _compatible(row, event, other, alternative):
    if row.printed_date and other.printed_date and row.printed_date != other.printed_date:
        return False
    return _signature(row,event)[1:] == _signature(other,alternative)[1:]

def compare_parsers(document, primary, primary_rows, checkpoint=None):
    """Compatibility entry point; no whole-document alternatives are retained."""
    return {}

def choose_page_parser(document, layout, text, page_no, primary, primary_rows, alternatives=None):
    scoped = page_document(document, layout, text) if layout else {
        **document, "document": {**document.get("document", {}), "full_text": text},
        "layout": {**document.get("layout", {}), "pages": []}}
    diagnostics = []
    candidates = []
    empty_rows = {}
    groups = defaultdict(list)
    for parser in load_parsers():
        try:
            if parser.parser_id == "movement_list" and parser.score_document(scoped) <= 0:
                rows = ()
            else:
                rows = parser.parse_document(scoped)
            if layout and any(row.line.page_no != page_no for row in rows):
                raise ValueError("Engine returned rows outside source page")
            count = sum(len(row.events) for row in rows)
            diagnostics.append({"parser_id":parser.parser_id,"score":100 if count else 0,
                                "events":count,"error":None})
            candidates.append((count, -parser.priority, parser))
            for row in rows:
                key = _line(row)
                prior = empty_rows.get(key)
                if prior is None or (row.unresolved_reason and not prior.unresolved_reason):
                    empty_rows[key] = row
                for event in row.events:
                    groups[key].append((parser,row,event))
        except Exception as exc:
            diagnostics.append({"parser_id":parser.parser_id,"score":0,"events":0,
                                "error":f"{type(exc).__name__}: {exc}"})
    parser = max(candidates, key=lambda x:x[:2])[2] if candidates else primary
    rows = []
    conflicts = []
    accepted = []
    for key in sorted(empty_rows, key=lambda x:empty_rows[x].line.line_no):
        base = empty_rows[key]
        items = groups.get(key, [])
        # Connected overlapping source ranges represent the same printed punch.
        clusters = []
        for item in items:
            matching = [c for c in clusters if any(_overlap(item[2], other[2]) for other in c)]
            if not matching:
                clusters.append([item])
            else:
                merged = [item]
                for c in matching:
                    merged.extend(c)
                    clusters.remove(c)
                clusters.append(merged)
        output_by_date = defaultdict(list)
        unresolved = [base.unresolved_reason] if base.unresolved_reason else []
        for cluster in clusters:
            first = cluster[0]
            if any(not _compatible(first[1],first[2], item[1],item[2]) for item in cluster[1:]):
                conflicts.append({"line_id":base.line.line_id, "candidates":[
                    {"engine":p.parser_id,"day":r.day,"date":str(r.printed_date or ""),
                     "direction":e.event_kind,"time":e.event_time_hhmm,"anchor":_range(e)}
                    for p,r,e in cluster]})
                unresolved.append("conflicting engines at source anchor")
                continue
            # Prefer explicit printed date, then precise column slot, then lexical evidence.
            p,r,e = max(cluster,key=lambda item:(bool(item[1].printed_date),bool(item[2].source_slot),-item[0].priority))
            if not e.event_pattern.startswith(p.parser_id+":"):
                e = replace(e,event_pattern=p.parser_id+":"+e.event_pattern)
            output_by_date[(r.day,r.dow,r.printed_date)].append(e)
            accepted.append({"line_id":base.line.line_id,"time":e.event_time_hhmm,
                             "direction":e.event_kind,"engines":sorted({v[0].parser_id for v in cluster})})
        if not output_by_date:
            rows.append(replace(base,events=(),unresolved_reason="; ".join(unresolved) or None))
        else:
            for (day,dow,printed),events in output_by_date.items():
                events.sort(key=lambda e: (_range(e) or ("",0,0))[1])
                rows.append(ParsedRow(day,dow,base.line,tuple(events),printed,
                                      "; ".join(unresolved) or None))
    # Complementary non-overlapping events are not disagreements.
    return parser, rows, {"selected":parser.parser_id,"candidates":diagnostics,
                          "disagreement":bool(conflicts),"differences":conflicts,
                          "conflicts":[],"anchor_conflicts":conflicts,"accepted":accepted}
