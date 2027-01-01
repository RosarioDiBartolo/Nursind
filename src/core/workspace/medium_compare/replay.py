"""Replay the same parser on frozen layouts, with no dates from filenames."""

from copy import deepcopy
from pathlib import Path

from core.events.extraction.page_analysis import parse_document_pages
from core.workspace.attendance_medium import _reading_cells
from core.workspace.weekday_replay_compare import document

from .alignment import event_value


def replay(key, layout, previous=None, identity=None):
    digest, number = key.split("-")
    target = int(number)
    if layout["page_no"] != target:
        raise ValueError("unbound_replay")
    doc = document(deepcopy(layout))
    context = {"source_doc_json": "frozen.json"}
    if previous is not None:
        if previous["page_no"] != target - 1 or not identity or not all(identity):
            raise ValueError("unbound_previous")
        doc["layout"]["pages"].insert(0, deepcopy(previous))
        doc["source"] = dict(zip(("employee", "employee_id"), identity, strict=True))
        context.update({"source_" + k: v for k, v in doc["source"].items()})
    doc["extraction"] = {"source_sha256": digest}
    result, events, pages, *_ = parse_document_pages(
        document=doc, source_context=context, source_path=Path("frozen.json"),
        max_unmatched_examples_per_file=0,
    )
    targets = [p for p in pages if int(p["page_no"]) == target]
    if result["status"] != "ok" or len(targets) != 1:
        raise ValueError("invalid_replay")
    page = targets[0]
    evidence = (page.get("_evidence") or {}).get("adjacent_period") or {}
    source = page.get("year_month_source")
    if source == "filename":
        raise ValueError("unbound_period")
    target_events = [e for e in events if int(e["source_page_no"]) == target]
    parsed = [event_value(e) for e in target_events]
    # A parser may produce a value with no usable event-to-word reference.
    # Report those values separately and never attribute a guessed position.
    try:
        cells = _reading_cells(layout, target_events, page)
    except ValueError:
        cells = {}
    return dict(
        period_source=source,
        year=page.get("page_year"),
        month=page.get("page_month"),
        blockers=evidence.get("reasons", []),
        boundary=evidence.get("bounds"),
        events=parsed,
        cells=cells,
        unlocated=len(parsed) - len(cells),
    )
