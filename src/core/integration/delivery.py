"""Materialize active integrations for one delivery using the ordinary event schema."""
from collections import Counter
from datetime import date

from core.events.extraction.writers import EVENT_COLUMNS, write_rows_csv
from core.integration.service import HISTORY, snapshot
from core.drive.io_json import write_json
from core.parsing import calendar_dow


def delivery_inputs(roots, folder, cache):
    events = []
    counts = Counter()
    audit = []
    for root in roots:
        if not (root / HISTORY).exists():
            continue
        result = snapshot(root)
        audit.append(dict(lot=str(root), coverage=result["coverage"], history=result["history"]))
        pages = {p["page"]["page_ref"]: p["page"] for p in result["pages"]}
        for item in result["history"]:
            if item["status"] != "active" or item["kind"] != "event":
                continue
            page = pages[item["page_ref"]]
            counts[root, page["source_file_id"], "raw"] += 1
            if item["time"] in {"00:00", "24:00"}:
                continue
            counts[root, page["source_file_id"], "clean"] += 1
            ref = f"{item['page_ref']}:integration:{item['target']}"
            events.append({**page, "event_id": ref, "source_event_ref": ref,
                           "source_origin": "ai_integration", "parser_id": "ai_integration",
                           "source_page_no": page["page_no"], "source_line_id": item["line"],
                           "source_line_no": item["evidence"].get("line_no"),
                           "event_ts": f"{item['date']} {item['time']}:00",
                           "dow": calendar_dow(date.fromisoformat(item["date"])),
                           "event_time_hhmm": item["time"], "event_kind": item["direction"],
                           "event_raw": item["evidence"].get("text") or item["time"]})
    if audit:
        write_json(str(folder / "integrazioni.json"), audit)
    if events:
        path = cache / "integrazioni.cleaned.csv"
        write_rows_csv(rows=events, columns=EVENT_COLUMNS, out_csv=path)
        return path, counts
    return None, counts

