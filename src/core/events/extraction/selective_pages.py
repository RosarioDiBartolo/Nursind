"""Read a coherent published generation for page-selective event extraction.

Reuse only pages proved complete for identical document input. Do not copy
old page checkpoints into the current parser's namespace.
"""
from collections import defaultdict
import csv
import json
import logging
from pathlib import Path

from core.drive.io_json import load_json
from core.pipeline.fingerprints import fingerprint
from .page_analysis import LOW_COVERAGE_RATIO
from .source_context import load_manifest_document, resolve_source_context
from .versioning import document_fingerprint, page_parser_run, parser_run_descriptor
from .writers import EVENT_COLUMNS, PAGE_COLUMNS

log = logging.getLogger(__name__)
COMPLETE_STATES = frozenset({"COMPLETE", "EMPTY_VALID", "NON_ATTENDANCE"})


def is_complete_page(row):
    return (
        row.get("quality_state") in COMPLETE_STATES | {"READY", "EXCLUDED", "CLOSED_WITH_LIMITATIONS"}
        and str(row.get("review_required", "")).lower() in {"false", "0"}
        and not str(row.get("decision", "")).startswith("error")
        and not row.get("parse_error")
        and int(row.get("events_dropped_missing_year_month") or 0) == 0
    )


def count_complete_pages(path):
    with Path(path).open(encoding="utf-8-sig", newline="") as stream:
        rows = csv.DictReader(stream)
        if not {"quality_state", "review_required", "page_ref"}.issubset(rows.fieldnames or ()):
            raise ValueError("Missing page quality columns")
        total = complete = 0
        for row in rows:
            total += 1
            complete += is_complete_page(row)
    return total, complete


def input_identities(rows, input_dir):
    ordered = []
    by_document = {}
    for row in rows:
        payload = load_manifest_document(row, input_dir=input_dir)
        ref = resolve_source_context(row, payload or {}, input_dir=input_dir)["source_doc_json"]
        if ref in by_document:
            raise ValueError(f"Duplicate document reference: {ref}")
        digest = document_fingerprint(row, payload, input_dir)
        ordered.append(digest)
        by_document[ref] = digest
    return fingerprint(ordered), by_document


def _csv_rows(path, columns):
    with Path(path).open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        if not set(columns).issubset(reader.fieldnames or ()):
            raise ValueError(f"Missing columns in {path}")
        yield from reader


class PreviousPublication:
    """Index previous results; read large evidence records by file offset."""

    def __init__(self, paths, aggregate, identities):
        self.paths = paths
        self.identities = identities
        self.manifest = load_json(str(paths["run_manifest"]))
        if self.manifest.get("status") not in {"complete", "incomplete"}:
            raise ValueError("Previous event publication is not finalized")
        if not self.manifest.get("run_id") or not self.manifest.get("parser_fingerprint"):
            raise ValueError("Previous publication lacks parser provenance")
        old_identities = self.manifest.get("document_fingerprints")
        if aggregate == self.manifest.get("input_fingerprint"):
            unchanged = set(identities)
        elif isinstance(old_identities, dict):
            unchanged = {ref for ref, digest in identities.items()
                         if old_identities.get(ref) == digest}
        else:
            raise ValueError("Legacy baseline inputs changed; run full Extract Events before selective reuse")
        self.pages = defaultdict(dict)
        all_refs = set()
        selected = {}
        self.events = defaultdict(list)
        self.offsets = {}
        self.runs = {}
        stats = self.manifest.get("stats", {})
        for row in _csv_rows(paths["pages_csv"], PAGE_COLUMNS):
            ref = row["page_ref"]
            doc = row["source_doc_json"]
            number = int(row["page_no"])
            if ref != f"{doc}#p{number}" or ref in all_refs:
                raise ValueError(f"Invalid or duplicate previous page reference: {ref}")
            all_refs.add(ref)
            if doc not in unchanged or not is_complete_page(row):
                continue
            prior = page_parser_run(self.manifest, ref)
            if not prior or not prior.get("run_id") or not prior.get("parser_fingerprint"):
                raise ValueError(f"Missing original parser provenance for {ref}")
            run_id = prior["run_id"]
            self.runs[run_id] = parser_run_descriptor(prior)
            self.pages[doc][number] = (row, run_id)
            selected[ref] = row
        if len(all_refs) != stats.get("pages_total"):
            raise ValueError("Previous pages.csv count differs from run manifest")
        event_count = 0
        for row in _csv_rows(paths["events_csv"], EVENT_COLUMNS):
            event_count += 1
            ref = f"{row['source_doc_json']}#p{int(row['source_page_no'])}"
            if ref not in all_refs:
                raise ValueError(f"Orphan previous event: {ref}")
            if ref in selected:
                self.events[ref].append(row)
        if event_count != stats.get("events_extracted"):
            raise ValueError("Previous events.csv count differs from run manifest")
        for ref, row in selected.items():
            if len(self.events.get(ref, ())) != int(row["events_extracted"] or 0):
                raise ValueError(f"Previous event count differs for {ref}")
        seen = set()
        with Path(paths["page_evidence"]).open("rb") as stream:
            while True:
                offset = stream.tell()
                raw = stream.readline()
                if not raw:
                    break
                record = json.loads(raw)
                ref = record["page_ref"]
                if ref in seen or ref not in all_refs:
                    raise ValueError(f"Invalid previous evidence reference: {ref}")
                seen.add(ref)
                if ref in selected:
                    self.offsets[ref] = offset
        if seen != all_refs:
            raise ValueError("Previous page evidence is incomplete")
        log.info("Selective baseline: %s complete unchanged pages; %s previous pages total",
                 len(selected), len(all_refs))

    @classmethod
    def load(cls, paths, aggregate, identities, report_path=None):
        keys = ("run_manifest", "pages_csv", "events_csv", "page_evidence")
        present = [Path(paths[key]).is_file() for key in keys]
        if not any(present):
            return None
        if not all(present):
            raise ValueError("Previous publication is missing artifacts; use a full event run to repair it")
        prior = cls(paths, aggregate, identities)
        if report_path and Path(report_path).is_file():
            report = load_json(str(report_path))
            if report.get("inputs", {}).get("parser_run", {}).get("run_id") != prior.manifest["run_id"]:
                log.warning("Previous report is stale; reusing verified pages and manifest")
        return prior

    def for_document(self, doc, digest):
        if self.identities.get(doc) != digest:
            raise RuntimeError(f"Input changed during selective extraction: {doc}")
        retained = {}
        origins = {}
        if doc not in self.pages:
            return retained, origins
        with Path(self.paths["page_evidence"]).open("rb") as stream:
            for number, (raw, run_id) in self.pages[doc].items():
                row = dict(raw)
                ref = row["page_ref"]
                stream.seek(self.offsets[ref])
                evidence = json.loads(stream.readline())
                if evidence.pop("page_ref") != ref:
                    raise ValueError(f"Evidence changed during selective extraction: {ref}")
                row["_evidence"] = evidence
                row["review_required"] = False
                row["relevant_for_coverage"] = str(row["relevant_for_coverage"]).lower() == "true"
                for key in ("page_no", "rows_considered", "rows_with_events", "rows_without_events",
                            "events_extracted", "events_dropped_missing_year_month"):
                    row[key] = int(row[key] or 0)
                relevant = row["relevant_for_coverage"]
                coverage = float(row["coverage_ratio_page"]) if row["coverage_ratio_page"] else None
                retained[number] = {
                    "page": row,
                    "events": self.events.get(ref, []),
                    "missing": [],
                    "low": [{"page_no": number, "coverage_ratio_page": coverage}]
                    if relevant and coverage is not None and coverage < LOW_COVERAGE_RATIO else [],
                    "examples": [],
                    "counters": [row["rows_considered"] if relevant else 0,
                                 row["rows_with_events"] if relevant else 0,
                                 row["rows_without_events"] if relevant else 0,
                                 row["events_extracted"], row["events_dropped_missing_year_month"],
                                 int(relevant), int(row["decision"] == "skipped_non_event"), 0],
                }
                origins[ref] = run_id
        return retained, origins
