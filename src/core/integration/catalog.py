"""Build the agent's read-only page catalogue from one published extraction."""
import re
import json
import logging
from time import perf_counter
from collections import defaultdict
from pathlib import Path

from core.events.extraction.parsers.common import get_layout_pages
from core.events.extraction.bologna_layout import decode_bologna_layout
from core.events.extraction.saved_frame import valid_frame
from core.events.extraction.parsers.structural_rows import probable_daily_prefix
from core.events.extraction.versioning import MANIFEST_NAME, page_parser_run
from core.events.extraction.source_context import build_source_file_ref
from core.pipeline.completion import track_progress
from core.pipeline.fingerprints import file_digest, fingerprint
from core.tools.recupero_lacune.inventory import read_rows

logger = logging.getLogger(__name__)

ALLOWED = {"PARTIAL", "AMBIGUOUS"}
CLOSED = {"COMPLETE", "EMPTY_VALID", "NON_ATTENDANCE"}


def allowed_page(page):
    if "functional_state" in page:
        return page["functional_state"] == "REVIEW_REQUIRED"
    return page["quality_state"] in ALLOWED or (page.get("semantic_review", False) and
            page["quality_state"] in {"UNRECOGNIZED", "UNSUPPORTED"})


def line_key(item):
    return str(item.get("line_id") or item.get("source_line_id") or
               f"line:{item.get('line_no') or item.get('source_line_no') or ''}")


def conflict_anchor(item, conflict):
    if item.get("line_id") != conflict.get("line_id"):
        return False
    for candidate in conflict["candidates"]:
        anchor = candidate.get("anchor")
        if anchor:
            axis, start, end = anchor
            index = item.get("word_index" if axis == "word" else "char_start")
            if index is not None and start <= index <= end:
                return True
    return False


def occupies(candidate, event, *, allow_time_fallback=True):
    if line_key(candidate) != line_key(event):
        return False
    ref = event["source_event_ref"]
    word = re.search(r":w(\d+)(?:-(\d+))?$", ref)
    idx = candidate.get("word_index")
    if word and idx is not None:
        return int(word[1]) <= idx <= int(word[2] or word[1])
    col = re.search(r":col=?(\d+)$", ref)
    if col and candidate.get("char_start") is not None:
        return int(col[1]) == candidate["char_start"] + 1
    return bool(allow_time_fallback and candidate.get("time") and candidate["time"] == event["event_time_hhmm"])


def decoded_frame(payload, physical, page, evidence):
    """Bind only the exact CID frame already fingerprinted by the parser."""
    digest = payload.get("extraction", {}).get("source_sha256")
    number = physical.get("page_no")
    doc = page.get("source_doc_json")
    file_id = payload.get("source", {}).get("file_id")
    if (not isinstance(digest, str) or not re.fullmatch("[0-9a-f]{64}", digest)
            or page.get("source_mismatch") or page.get("source_digest") != digest
            or not file_id or file_id != page.get("source_file_id")
            or evidence.get("source_digest") != digest or not doc
            or evidence.get("page_ref") != f"{doc}#p{number}"
            or page.get("page_ref") != evidence["page_ref"]
            or str(number) != page.get("page_no")
            or [p for p in get_layout_pages(payload) if str(p.get("page_no")) == str(number)] != [physical]
            or not valid_frame(physical)
            or any(not isinstance(line.get("text"), str) for line in physical.get("lines", []))):
        return None
    decoded = decode_bologna_layout({"layout": {"pages": [physical]}, "document": {}})
    frame = decoded["layout"]["pages"][0]
    if frame != physical and fingerprint(frame) == evidence.get("layout_revision"):
        return frame
    return None


def page_catalog(page, evidence, events, layout):
    candidates = evidence["punches"] + evidence["uncertain"]
    conflicts = evidence.get("parser_comparison", {}).get("anchor_conflicts", [])
    for conflict in conflicts:
        line = conflict.get("line_id")
        # Multiple engine interpretations of a physical anchor are one gap.
        alternatives = conflict["candidates"]
        anchors = [v["anchor"] for v in alternatives if v.get("anchor")]
        if not anchors:
            continue
        axis, start, _ = anchors[0]
        field = "word_index" if axis == "word" else "char_start"
        if any(conflict_anchor(c, conflict) for c in candidates):
            continue
        candidates.append(dict(line_id=line, kind="engine_conflict", status="conflict",
                               reason="engine_conflict", alternatives=alternatives, **{field: start}))
    dates = {line_key(row): row for row in evidence["row_dates"]}
    rows = {line_key(row): row for row in evidence["rows"]}
    targets = {}

    def add(kind, anchor, **details):
        key = kind + ":" + fingerprint(anchor)[:24]
        targets[key] = dict(kind=kind, **details)

    year, month = page["page_year"], page["page_month"]
    period = f"{int(year):04d}-{int(month):02d}" if year and month else None
    established_periods = {r["date"][:7] for r in dates.values()
                           if r.get("date") and not r.get("weekday_mismatch")}
    for item in candidates:
        if item.get("status") == "matched" or any(occupies(item, e) for e in events):
            continue
        anchor = [line_key(item), item.get("word_index"), item.get("char_start"), item.get("text")]
        add("event", anchor, line=line_key(item), evidence=item)
    # Whole unrecognized tables may have no independent time candidates. Offer
    # actual source lines, retaining their text as evidence for later replays.
    unrecognized = page["quality_state"] in {"UNRECOGNIZED", "UNSUPPORTED"}
    missing_rows = {k: v for k, v in rows.items()
                    if (v.get("status") == "unresolved" or unrecognized) and not v.get("absence_evidence")}
    known_lines = set(rows) | set(dates) | {line_key(e) for e in events}
    for physical in layout:
        key = line_key(physical)
        if key not in known_lines and probable_daily_prefix(physical.get("text") or ""):
            missing_rows[key] = physical
    lines = {**missing_rows, **{line_key(c): c for c in candidates}, **rows, **dates}
    for line, item in lines.items():
        resolved = dates.get(line, {})
        has_event_date = any(line_key(e) == line and e.get("event_ts") for e in events)
        if not has_event_date and (not resolved.get("date") or resolved.get("weekday_mismatch")):
            add("date", line, line=line, evidence=item)
        if line in missing_rows and not any(line_key(c) == line for c in candidates):
            for direction in ("E", "U"):
                if not any(line_key(e) == line and e["event_kind"] == direction for e in events):
                    add("event", [line, direction], line=line, evidence=missing_rows[line],
                        direction=direction)
    if (not period and len(established_periods) <= 1
            and any(target["kind"] == "date" for target in targets.values())):
        add("period", "page")
    row_refs = {fingerprint(line)[:24]: line for line in lines}
    return dict(page=page, period=period, daily_rows=list(rows.values()), row_dates=dates,
                pdf_row_targets=False,
                row_refs=row_refs, parser_trace=evidence.get("parser_trace", []),
                date_evidence=evidence.get("row_date_evidence", []),
                period_evidence=evidence.get("page_date", {}),
                protected_events=events, candidates=candidates, targets=targets,
                pdf_ref=page.get("source_file_link") or (
                    f"https://drive.google.com/open?id={page['source_file_id']}" if page["source_file_id"] else page["source_doc_json"]),
                engine_conflicts=conflicts, validation=evidence.get("validation", {}),
                revision=fingerprint([page, evidence, events, layout]))


def catalogue(root, *, include_semantic=False, verify_pdf=True, directory=None):
    started = perf_counter()
    logger.info("Catalogo | lettura pages.csv")
    directory = directory if directory is not None else root / "events"
    if (directory / ".publication/pending.json").exists():
        raise ValueError("Pubblicazione parser incompleta")
    semantic_review = include_semantic or (root / "parsed/run_manifest.json").is_file()
    manifest_path = directory / MANIFEST_NAME
    manifest = json.loads(manifest_path.read_bytes()) if manifest_path.exists() else {}
    pages = {}
    for page in track_progress(read_rows(directory / "pages.csv"), total=None, stage="Catalogo | lettura pagine"):
        key = page["page_ref"]
        if key in pages:
            raise ValueError(f"Pagina duplicata: {key}")
        pages[key] = page
    logger.info("Catalogo | %d pagine censite (%.1fs); lettura events.csv", len(pages), perf_counter() - started)
    grouped = defaultdict(list)
    event_started = perf_counter()
    event_count = 0
    for event in track_progress(read_rows(directory / "events.csv"), total=None, stage="Catalogo | indicizzazione eventi"):
        event_count += 1
        key = f"{event['source_doc_json']}#p{event['source_page_no']}"
        if key not in pages or pages[key]["source_file_id"] != event["source_file_id"]:
            raise ValueError(f"Evento senza pagina coerente: {key}")
        grouped[key].append(event)
    logger.info("Catalogo | %d eventi indicizzati (%.1fs); lettura evidenze e layout",
                event_count, perf_counter() - event_started)
    with (directory / "page_evidence.jsonl").open(encoding="utf-8-sig") as stream:
        return catalogue_records(root, manifest, pages, grouped, map(json.loads, stream),
                                 include_semantic, semantic_review, verify_pdf)


def catalogue_records(root, manifest, pages, grouped, records, include_semantic=True,
                      semantic_review=True, verify_pdf=False, document_payload=None):
    started = perf_counter()
    result = {}
    last_doc, layouts = None, {}
    for evidence in track_progress(records, total=len(pages), stage="Catalogo | evidenze"):
        key = evidence["page_ref"]
        if key not in pages or key in result:
            raise ValueError(f"Evidenza pagina incoerente: {key}")
        page, events = pages[key], grouped[key]
        origin = page_parser_run(manifest, key) or {}
        page["parser_run"] = {k: origin[k] for k in ("run_id", "parser_version", "parser_fingerprint")
                              if k in origin}
        if len(events) != int(page["events_extracted"]):
            raise ValueError(f"Conteggio eventi incoerente: {key}")
        doc = root / "documents/docs" / Path(page["source_doc_json"]).name
        if doc != last_doc:
            last_doc = doc
            legacy_layout_match = None
            payload = document_payload if document_payload is not None else (json.loads(doc.read_bytes()) if doc.is_file() else {})
            layouts = {str(p["page_no"]): p for p in get_layout_pages(payload)}
            source = payload.get("source", {})
            digest = payload.get("extraction", {}).get("source_sha256")
            mismatch = False
            if verify_pdf and (source.get("local") or source.get("source_kind") == "local_pdf"):
                path = Path(source.get("drive_path") or "")
                actual = file_digest(path) if path.is_file() else None
                mismatch = actual is None or bool(digest and actual != digest)
                digest = actual
        captured = evidence.get("source_digest")
        page["source_digest"] = captured or digest
        page["source_mismatch"] = mismatch or bool(captured and captured != digest)
        if semantic_review and page["quality_state"] in {"UNRECOGNIZED", "UNSUPPORTED"}:
            page["semantic_review"] = True
        concrete = (any(c.get('status') != 'matched' for c in evidence.get('punches', ()))
                    or evidence.get('uncertain') or evidence.get('validation', {}).get('issues'))
        if allowed_page(page) or (include_semantic and concrete):
            layout = [dict(line_id=l.get("line_id"), line_no=i, text=l.get("text"))
                      for i, l in enumerate(layouts.get(page["page_no"], {}).get("lines", []), 1)]
            result[key] = page_catalog(page, evidence, events, layout)
        else:
            result[key] = dict(page=page, targets={}, protected_events=events,
                               row_dates={line_key(d): d for d in evidence.get("row_dates", [])},
                               period=(f"{int(page['page_year']):04d}-{int(page['page_month']):02d}"
                                       if page["page_year"] and page["page_month"] else None))
        physical = layouts.get(page["page_no"], {})
        layout_matches = physical and evidence.get("layout_revision") == fingerprint(physical)
        if physical and not layout_matches and evidence.get("layout_revision"):
            rebound = decoded_frame(payload, physical, page, evidence)
            if rebound is not None:
                physical, layout_matches = rebound, True
        if physical and not evidence.get("layout_revision") and legacy_layout_match is None:
            ctx = {k: page.get(k) or None for k in ("source_doc_json", "source_file_id", "source_file_name",
                    "source_employee", "source_drive_path", "source_file_link")}
            ctx["source_file_ref"] = build_source_file_ref(employee=ctx["source_employee"],
                file_name=ctx["source_file_name"], file_id=ctx["source_file_id"], doc_json=ctx["source_doc_json"])
            expected = manifest.get("document_fingerprints", {}).get(page["source_doc_json"])
            legacy_layout_match = bool(expected and expected == fingerprint([ctx, payload]))
        if physical and not evidence.get("layout_revision"):
            layout_matches = legacy_layout_match
        if layout_matches:
            result[key]["spatial_context"] = physical
        if include_semantic:
            view = result[key]
            view.setdefault("revision", fingerprint([page, evidence, events]))
            view["semantic_evidence"] = evidence
            view["semantic_layout"] = layouts.get(page["page_no"], {})
            view["semantic_origin"] = origin
    if pages.keys() != result.keys():
        raise ValueError("Evidenze mancanti per una o più pagine")
    logger.info("Catalogo | completato: %d pagine (%.1fs totali)", len(result), perf_counter() - started)
    return result

