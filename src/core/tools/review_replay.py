"""Replay only documents referenced by the review queue; export selected pages.

Replay uses full document context. Never overwrite operational events or
downstream reports: proposals must be reviewed before promotion.
"""
from collections import defaultdict
from pathlib import Path
import csv
import json

from core.events.extraction.page_analysis import parse_document_pages
from core.events.extraction.source_context import resolve_source_context
from core.events.extraction.writers import EVENT_COLUMNS, PAGE_COLUMNS, write_rows_csv
from core.drive.fs_utils import atomic_output

def replay_review(lot, out):
    lot, out = Path(lot).resolve(), Path(out).resolve()
    if out == lot or out == lot / "events" or out == lot / "documents":
        raise ValueError("Use a separate proposal directory")
    queue = lot / "events/review_queue.csv"
    targets = defaultdict(set)
    with queue.open(encoding="utf-8-sig", newline="") as stream:
        for row in csv.DictReader(stream):
            ref = str(row.get("source_doc_json") or "")
            if not ref:
                continue
            name = ref.replace("\\", "/").rsplit("/", 1)[-1]
            targets[name].add(int(row["page_no"]))
    events, pages, failures = [], [], []
    for name, numbers in targets.items():
        path = lot / "documents/docs" / name
        try:
            payload = json.loads(path.read_text(encoding="utf-8-sig"))
            source = payload.get("source", {})
            context = resolve_source_context(
                {**source, "doc_json": str(path)}, payload, input_dir=str(lot / "documents"))
            result, event_rows, page_rows, _, _ = parse_document_pages(
                document=payload, source_context=context, source_path=Path(source.get("file_name") or name),
                max_unmatched_examples_per_file=5)
            if result.get("status") != "ok":
                raise ValueError(result.get("error"))
            events.extend(e for e in event_rows if int(e["source_page_no"]) in numbers)
            pages.extend(p for p in page_rows if int(p["page_no"]) in numbers)
            missing = numbers - {int(p["page_no"]) for p in page_rows}
            if missing:
                failures.append(dict(document=name, pages=sorted(missing), error="missing_replayed_pages"))
        except (OSError, ValueError, TypeError, KeyError, RuntimeError) as exc:
            failures.append(dict(document=name, pages=sorted(numbers), error=f"{type(exc).__name__}: {exc}"))
    out.mkdir(parents=True, exist_ok=True)
    write_rows_csv(rows=events, out_csv=out / "proposed_events.csv", columns=EVENT_COLUMNS)
    write_rows_csv(rows=pages, out_csv=out / "proposed_pages.csv", columns=PAGE_COLUMNS)
    with atomic_output(out / "proposed_evidence.jsonl", encoding="utf-8") as stream:
        for page in pages:
            stream.write(json.dumps({"page_ref": page["page_ref"], **page.get("_evidence", {})}, ensure_ascii=False)+"\n")
    report = dict(documents=len(targets), requested_pages=sum(map(len,targets.values())),
                  proposed_pages=len(pages), proposed_events=len(events), failures=failures)
    with atomic_output(out / "review_replay.report.json", encoding="utf-8") as stream:
        json.dump(report, stream, indent=2, ensure_ascii=False)
    return report
