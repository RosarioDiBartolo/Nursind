"""Compare whole-document parser results without merging alternative events."""
from collections import defaultdict, Counter
from .parsers.loader import load_parsers
from .parsers.router import page_document


def compare_parsers(document, primary, primary_rows, checkpoint=None):
    results = {}
    for parser in load_parsers():
        try:
            rows = primary_rows if parser.parser_id == primary.parser_id else (checkpoint.parser_rows(parser, document) if checkpoint else parser.parse_document(document))
            pages = defaultdict(list)
            for row in rows:
                pages[row.line.page_no or 1].append(row)
            results[parser.parser_id] = (parser, pages, None)
        except Exception as exc:
            results[parser.parser_id] = (parser, {}, f"{type(exc).__name__}: {exc}")
    return results


def _signature(rows):
    return Counter((row.line.line_id or row.line.line_no, str(row.printed_date or ""),
                    event.day, event.day_offset, event.event_kind, event.event_time_hhmm)
                   for row in rows for event in row.events)


def choose_page_parser(document, layout, text, page_no, primary, primary_rows, alternatives):
    scoped = page_document(document, layout, text) if layout else document
    candidates = []
    diagnostics = []
    for parser, pages, error in alternatives.values():
        try:
            score = int(parser.score_document(scoped))
        except Exception as exc:
            score, error = -1, f"{type(exc).__name__}: {exc}"
        rows = pages.get(page_no, [])
        diagnostics.append({"parser_id": parser.parser_id, "score": score,
                            "events": sum(len(row.events) for row in rows), "error": error})
        if score > 0 and not error:
            candidates.append((score, parser.parser_id == primary.parser_id, -parser.priority,
                               parser.parser_id, parser, rows))
    if candidates:
        selected = max(candidates, key=lambda x: x[:4])
        parser, rows = selected[4:]
    else:
        parser, rows = primary, primary_rows
    accepted = _signature(rows)
    differences = []
    for _, _, _, _, candidate, other in candidates:
        if candidate.parser_id == parser.parser_id:
            continue
        proposed = _signature(other)
        if proposed != accepted:
            differences.append({'parser_id': candidate.parser_id,
                                'only_selected': [list(x) for x in (accepted - proposed).elements()],
                                'only_alternative': [list(x) for x in (proposed - accepted).elements()]})
    conflicts = []
    for row in rows:
        for event in row.events:
            if getattr(event, 'source_word_start', None) is None or not event.line.line_id:
                continue
            for _, _, _, _, candidate, other in candidates:
                if candidate.parser_id == parser.parser_id:
                    continue
                for alternative in (e for r in other for e in r.events):
                    if (alternative.line.line_id == event.line.line_id and
                            alternative.source_word_start == event.source_word_start and
                            (alternative.day, alternative.day_offset, alternative.event_kind, alternative.event_time_hhmm) !=
                            (event.day, event.day_offset, event.event_kind, event.event_time_hhmm)):
                        conflicts.append(event)
                        break
    return parser, rows, {'selected': parser.parser_id, 'candidates': diagnostics,
                          'disagreement': bool(differences), 'differences': differences,
                          'conflicts': [(e.line.line_id, e.source_word_start, e.day, e.event_kind, e.event_time_hhmm) for e in conflicts]}
