"""Stream document results to staged files; recover interrupted publication."""
import csv
import json
import shutil
import logging
from collections import Counter
from pathlib import Path
from core.drive.io_json import write_json, load_json
from core.drive.fs_utils import atomic_output
from .writers import EVENT_COLUMNS, PAGE_COLUMNS
from .versioning import MANIFEST_NAME

log = logging.getLogger(__name__)

UNRESOLVED = ["page_ref", "source_file_id", "page_no", "kind", "line_id", "word_index",
              "text", "time", "direction", "bbox", "status", "reason", "page_word_index", "word_start", "word_end",
              "char_start", "char_end", "line_no", "context", "category", "event_id", "source_event_ref"]


class EventOutputWriter:
    def __init__(self, root, events_name, pages_name, *, versioned=False):
        self.root = root.resolve()
        pages = self.root / pages_name
        self.paths = {"events_csv": self.root / events_name, "pages_csv": pages,
                      "page_evidence": pages.parent / "page_evidence.jsonl",
                      "review_queue": pages.parent / "review_queue.csv",
                      "unresolved_evidence": pages.parent / "unresolved_evidence.csv"}
        if versioned:
            self.paths["run_manifest"] = self.root / MANIFEST_NAME
        self.outputs = {k: str(v.resolve()) for k,v in self.paths.items()}
        self.work = self.root / ".publication"
        self.journal = self.work / "pending.json"
        self.event_count = self.page_count = self.review_count = self.non_attendance_count = 0
        self.quality_states = Counter()
        self.disagreement_count = 0

    def _recover(self):
        if self.journal.exists():
            for entry in load_json(str(self.journal)):
                target = Path(entry["target"])
                if entry["existed"]:
                    with open(entry["backup"], "rb") as source, atomic_output(target, "wb") as dest:
                        shutil.copyfileobj(source, dest)
                else:
                    target.unlink(missing_ok=True)
            self.journal.unlink()
        # Keep the staging directory: Drive/Windows may allow file writes but
        # deny removal of the directory itself. Never discard a pending journal
        # before rollback has finished.
        if self.work.exists():
            for child in self.work.iterdir():
                if child.is_dir():
                    shutil.rmtree(child)
                else:
                    child.unlink()

    def __enter__(self):
        self._recover()
        self.work.mkdir(parents=True, exist_ok=True)
        self.handles = {}
        self.writers = {}
        for key in self.paths:
            handle = (self.work / key).open("w", encoding="utf-8", newline="")
            self.handles[key] = handle
            if key not in {"page_evidence", "run_manifest"}:
                columns = EVENT_COLUMNS if key == "events_csv" else UNRESOLVED if key == "unresolved_evidence" else PAGE_COLUMNS
                writer = csv.DictWriter(handle, fieldnames=columns, extrasaction="ignore")
                writer.writeheader()
                self.writers[key] = writer
        return self

    def append(self, events, pages):
        self.writers["events_csv"].writerows(events)
        self.event_count += len(events)
        for page in pages:
            self.page_count += 1
            self.writers["pages_csv"].writerow(page)
            if page.get("review_required"):
                self.review_count += 1
                self.writers["review_queue"].writerow(page)
            self.non_attendance_count += page.get("quality_state") == "NON_ATTENDANCE"
            self.quality_states[page.get("quality_state") or "UNKNOWN"] += 1
            self.disagreement_count += "parser_disagreement" in (page.get("quality_reasons") or "")
            evidence = page.get("_evidence", {})
            self.handles["page_evidence"].write(json.dumps({"page_ref": page["page_ref"], **evidence}, ensure_ascii=False) + "\n")
            for candidate in (evidence.get("punches", []) + evidence.get("uncertain", [])
                              + evidence.get("validation", {}).get("issues", [])):
                if candidate.get("status") != "matched":
                    self.writers["unresolved_evidence"].writerow({"page_ref": page["page_ref"],
                        "source_file_id": page.get("source_file_id"), "page_no": page["page_no"],
                        **candidate, "bbox": json.dumps(candidate.get("bbox"))})

    def set_manifest(self, manifest):
        json.dump(manifest, self.handles["run_manifest"], ensure_ascii=False, indent=2)

    def set_report(self, path, report):
        self.paths["report_json"] = Path(path).resolve()
        self.outputs["report_json"] = str(self.paths["report_json"])
        self.handles["report_json"] = (self.work / "report_json").open("w", encoding="utf-8")
        json.dump(report, self.handles["report_json"], ensure_ascii=False, indent=2)

    def __exit__(self, typ, value, traceback):
        for handle in self.handles.values():
            handle.close()
        if typ is not None:
            self._recover()
            return False
        entries = []
        for key, target in self.paths.items():
            backup = self.work / (key + ".backup")
            existed = target.is_file()
            if existed:
                shutil.copyfile(target, backup)
            entries.append({"target": str(target), "backup": str(backup), "existed": existed})
        write_json(str(self.journal), entries)
        try:
            for key, target in self.paths.items():
                with (self.work / key).open("rb") as source, atomic_output(target, "wb") as dest:
                    shutil.copyfileobj(source, dest)
        except BaseException:
            self._recover()
            raise
        self.journal.unlink()
        try:
            self._recover()
        except OSError as exc:
            # Publication is committed; housekeeping must not turn it into a
            # failed generation with an obsolete report. Retry cleanup on entry.
            log.warning("Published events; staging cleanup deferred: %s", exc)
        return False
