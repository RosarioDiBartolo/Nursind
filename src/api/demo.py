"""Generate a disposable, wholly synthetic Explorer catalogue."""
import json
from hashlib import sha256
from pathlib import Path

import fitz

from core.events.extraction.stream_outputs import EventOutputWriter
from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation
from core.semantic.parsing import publish_parsed
from core.semantic.merge import merge_integrations


def build_demo(root: Path):
    lot = root / "DEMO" / "SINTETICO"
    folder = lot / "documents" / "docs"
    folder.mkdir(parents=True)
    with progress_operation("Explorer demo | dataset sintetico") as progress:
        pdf = folder / "demo.pdf"
        with fitz.open() as doc:
            page = doc.new_page(width=200, height=200)
            page.insert_text((4, 12), "DEMO - DATI INVENTATI", fontsize=8)
            for x, label in ((4, "12"), (30, "E07:30"), (90, "U14:00")):
                page.insert_text((x, 25), label, fontsize=8)
            doc.save(str(pdf))
        layout = {"page_no": 1, "width": 200, "height": 200, "rotation_ccw": 0,
                  "words": [
                      {"word_index": 10, "text": "12", "x0": 4, "y0": 16, "x1": 15, "y1": 25},
                      {"word_index": 20, "text": "E07:30", "x0": 30, "y0": 16, "x1": 60, "y1": 25},
                      {"word_index": 30, "text": "U14:00", "x0": 90, "y0": 16, "x1": 120, "y1": 25}],
                  "lines": [{"line_id": "l1", "word_indices": [10, 20, 30],
                             "text": "12 E07:30 U14:00", "x0": 4, "y0": 16, "x1": 120, "y1": 25}]}
        (folder / "demo.json").write_text(json.dumps({
            "source": {"local": True, "drive_path": str(pdf.resolve()),
                       "file_name": "demo.pdf", "employee": "Esempio sintetico"},
            "document": {"page_count": 1},
            "layout": {"pages": [layout]},
            "extraction": {"source_sha256": sha256(pdf.read_bytes()).hexdigest()}
        }), encoding="utf-8")
        ref = "docs/demo.json#p1"
        source = {"source_file_id": "demo", "source_doc_json": "docs/demo.json",
                  "source_file_name": "demo.pdf", "source_employee": "Esempio sintetico"}
        day = "2020-11-12"
        event = {**source, "event_id": ref + ":1", "event_ts": day + " 07:30:00",
                 "event_kind": "E", "event_time_hhmm": "07:30", "source_page_no": 1,
                 "source_line_id": "l1", "source_event_ref": ref + ":line=l1:w1",
                 "parser_id": "explicit_punches"}
        evidence = {"rows": [{"line_id": "l1", "text": "12 E07:30 U14:00", "status": "matched"}],
                    "row_dates": [{"line_id": "l1", "date": day, "day": 12}],
                    "row_date_evidence": [{"line_id": "l1", "date": day, "word_indices": [10]}],
                    "punches": [{"line_id": "l1", "word_index": 2, "page_word_index": 30,
                                 "time": "14:00", "direction": "U", "status": "unresolved",
                                 "reason": "unmatched"}],
                    "uncertain": [], "validation": {"issues": []},
                    "layout_revision": fingerprint(layout)}
        row = {**source, "page_ref": ref, "page_no": 1, "page_year": 2020, "page_month": 11,
               "quality_state": "PARTIAL", "events_extracted": 1,
               "quality_reasons": "unmatched_punch_candidates", "_evidence": evidence}
        with EventOutputWriter(lot / "events", "events.csv", "pages.csv", versioned=True) as writer:
            writer.append([event], [row])
            writer.set_manifest({"run_id": "demo", "parser_version": "1", "code_fingerprint": "demo"})
        publish_parsed(lot)
        merge_integrations(lot)
        from core.workspace.store import Workspace
        Workspace(root/'.workspace.sqlite').import_lot('DEMO/SINTETICO',lot)
        progress.finish(details="lotti=1 | documenti=1 | pagine=1")
