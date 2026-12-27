"""Proposal-only scanner of existing AI observations and cached page diagnostics.

No image/OCR/review calls. Never resolve a date from this signature. All inputs
are already AI-reviewed; results are diagnostic only and never operational.
"""

import argparse
import collections
import contextlib
import datetime as dt
import hashlib
import json
import logging
import pathlib
import re
import sqlite3
import time
import zlib

from _bootstrap import bootstrap

bootstrap()
from core.drive.logging_utils import setup_logging
from core.pipeline.progress import progress_operation
from core.explorer.diagnostics import continuation as existing_continuation

CLOCK = re.compile(r"(?:[01]\d|2[0-3]):[0-5]\d\Z")


def canonical(x):
    return json.dumps(x, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")


def sha(x):
    return hashlib.sha256(x if isinstance(x, bytes) else x.encode("utf-8")).hexdigest()


def decode(x):
    return json.loads(zlib.decompress(x)) if isinstance(x, bytes) else json.loads(x)


def connect(path):
    return sqlite3.connect(path.resolve(strict=True).as_uri() + "?mode=ro", uri=True, timeout=2)


def source_event_rows(reading):
    return [
        (i, o) for i, o in enumerate(reading.get("observations", []), 1) if o.get("type") == "event"
    ]


def valid_box(box):
    return (
        isinstance(box, list)
        and len(box) == 4
        and all(isinstance(x, (int, float)) and 0 <= x <= 1 for x in box)
        and box[0] < box[2]
        and box[1] < box[3]
    )


def valid_date(value):
    try:
        return dt.date.fromisoformat(value)
    except (TypeError, ValueError):
        return None


def inferred(reading, i):
    return i in {
        v.get("input_index")
        for v in ((reading.get("metadata") or {}).get("direction_inference") or {}).get(
            "events", []
        )
    }


def clock_ok(o):
    return CLOCK.fullmatch(o.get("time") or "") is not None and o["time"] != "00:00"


def leading(reading):
    if reading.get("status") != "ok":
        return None
    events = source_event_rows(reading)
    if len(events) < 2:
        return None
    (i, o), (k, n) = events[:2]
    box = o.get("bbox")
    next_box = n.get("bbox")
    if (
        o.get("direction") != "U"
        or o.get("date")
        or o.get("day") is not None
        or not clock_ok(o)
        or inferred(reading, i)
        or not valid_box(box)
        or box[1] > 0.10
        or n.get("direction") != "E"
        or inferred(reading, k)
        or not valid_date(n.get("date"))
        or not clock_ok(n)
        or not valid_box(next_box)
        or next_box[1] <= box[3]
    ):
        return None
    return i, o, k, n


def trailing(reading):
    if reading.get("status") != "ok":
        return None
    events = source_event_rows(reading)
    if not events:
        return None
    i, o = events[-1]
    box = o.get("bbox")
    if (
        o.get("direction") != "E"
        or not valid_date(o.get("date"))
        or not valid_box(box)
        or box[1] < 0.8
        or not clock_ok(o)
        or inferred(reading, i)
    ):
        return None
    return i, o


def _page_signature(page):
    g = page["geometry"]
    r = page["page_record"]
    d = page["diagnostics"]
    if (
        r.get("parser_id") != "movement_list"
        or r.get("source_mismatch")
        or g.get("rotation_ccw")
        or not d.get("source_digest")
        or r.get("source_digest") != d.get("source_digest")
        or not g.get("layout_revision")
        or d.get("layout_revision") != g.get("layout_revision")
    ):
        return None
    return (
        r.get("source_doc_json"),
        r.get("source_file_id"),
        r.get("source_employee"),
        d["source_digest"],
    )


def cached_edge(page, observation, first):
    g = page["geometry"]
    d = page["diagnostics"]
    h = float(g.get("height") or 0)
    w = float(g.get("width") or 0)
    rows = d.get("rows") or []
    if h <= 0 or w <= 0 or not rows:
        return None
    # Select physical first/last clock-bearing diagnostic row, not arbitrary matching row.
    rows = [
        r
        for r in rows
        if isinstance(r.get("bbox"), list)
        and len(r["bbox"]) == 4
        and re.search(r"\b(?:[01]?\d|2[0-3]):[0-5]\d\b", r.get("text", ""))
    ]
    if not rows:
        return None
    row = min(rows, key=lambda a: a["bbox"][1]) if first else max(rows, key=lambda a: a["bbox"][1])
    clock = observation["time"]
    b = observation["bbox"]
    text = row.get("text", "")
    if not re.search(r"(?<!\d)" + re.escape(clock) + r"(?!\d)", text):
        return None
    if abs((row["bbox"][1] + row["bbox"][3]) / (2 * h) - (b[1] + b[3]) / 2) > 0.025:
        return None
    if max(row["bbox"][0] / w, b[0]) >= min(row["bbox"][2] / w, b[2]):
        return None
    dated = [x for x in d.get("row_dates", []) if x.get("line_id") == row.get("line_id")]
    if len(dated) != 1:
        return None
    date = dated[0].get("date")
    if dated[0].get("weekday_mismatch"):
        return None
    if first and date:
        return None  # date printed/resolved in head row: no candidate
    if not first and date and date != observation["date"]:
        return None  # conflict
    return dict(
        line_id=row.get("line_id"),
        text=text,
        bbox=row["bbox"],
        cached_date=date,
        date_corrob=bool(date),
        source_digest=d["source_digest"],
    )


def propose(current, previous, cur_reading, prior_reading):
    """Filter to machine candidates, never a resolved date; require cached boundary-clock evidence."""
    a, b = _page_signature(current), _page_signature(previous)
    if not a or a != b or not all(a) or not re.fullmatch(r"[0-9a-f]{64}", a[3]):
        return None, "source_document_employee_mismatch"
    if int(previous["page_record"]["page_no"]) + 1 != int(current["page_record"]["page_no"]):
        return None, "nonadjacent_page"
    if cur_reading.get("source_digest") != a[3] or prior_reading.get("source_digest") != a[3]:
        return None, "reading_digest_mismatch"
    if (
        cur_reading.get("page_ref") != current["page_ref"]
        or prior_reading.get("page_ref") != previous["page_ref"]
    ):
        return None, "reading_page_mismatch"
    lead, tail = leading(cur_reading), trailing(prior_reading)
    if not lead or not tail:
        return None, "unbound_leading_exit_or_trailing_entry"
    i, o, k, n = lead
    j, q = tail
    dec = [
        v
        for v in current.get("_decisions", [])
        if v.get("input_index") == i
        and v.get("action") == "unresolved"
        and v.get("reason") == "missing_day"
    ]
    if len(dec) != 1 or not dec[0].get("observation_id"):
        return None, "not_active_missing_day"
    cur_row, prev_row = cached_edge(current, o, True), cached_edge(previous, q, False)
    if not cur_row or not prev_row:
        return None, "no_cached_boundary_clock_or_date_conflict"
    if valid_date(q["date"]) >= valid_date(n["date"]):
        return None, "nonincreasing_neighbor_dates"
    if q["time"] >= o["time"]:
        return None, "not_same_day_clock_order"
    prior_dec = [
        v
        for v in previous.get("_decisions", [])
        if v.get("input_index") == j
        and v.get("resolved_date") == q["date"]
        and v.get("action") in ("added", "confirmed", "updated")
        and v.get("entity_id")
    ]
    if len(prior_dec) != 1:
        return None, "unrepresented_prior_dated_entry"
    try:
        old = existing_continuation(current, current["_decisions"], lambda: previous)
    except (KeyError, ValueError, TypeError):
        old = None
    return dict(
        current_observation=o,
        current_observation_index=i,
        current_observation_id=dec[0]["observation_id"],
        previous_observation=q,
        previous_observation_index=j,
        previous_observation_id=prior_dec[0].get("observation_id"),
        previous_ready_entity_id=prior_dec[0]["entity_id"],
        following_observation=n,
        previous_cached_row=prev_row,
        current_cached_row=cur_row,
        existing_explorer_candidate=old,
        candidate_prior_date=q["date"],
        disposition="HOLD_VISUAL_CONTINUATION_NOT_PROVEN",
        date_resolution=None,
        reviewed_page=True,
        operational_eligible=False,
        recovery_eligible=False,
        corrective_parse_eligible=False,
        review_eligible=False,
        gap_closure_eligible=False,
        usage="PREVIOUS_AI_REVIEW_DIAGNOSTIC_ONLY",
        production_action=None,
        limitations=[
            "No cached table-cell split proof: machine edge pattern alone is not proof of date.",
            "Prior AI date is a source-bound documentary observation, not an independent proof of visible date.",
        ],
    ), None


def read_detail(raw):
    d = decode(raw)
    page = d["page"]
    page["_decisions"] = d["decisions"]
    return page


LOG = logging.getLogger(__name__)
SCHEMA = "nursind.pipeline_audit.continuation_shadow.v1"


@contextlib.contextmanager
def snapshot(workspace, expected_revision):
    """Short read-only transaction. Each batch must start at the expected revision."""
    with contextlib.closing(connect(workspace)) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        revision = db.execute("SELECT value FROM metadata WHERE key='revision'").fetchone()
        if revision != (expected_revision,):
            raise ValueError(
                f"Workspace revision mismatch: expected {expected_revision}, found {revision}"
            )
        yield db


def load_proofs(root, revision):
    """Optional sealed independent proof set. Stale proof cannot imply confirmation."""
    if root is None:
        return {}, []
    root = root.resolve(strict=True)
    proofs, stale = {}, []
    for path in sorted(root.glob("bene-P*-proof.json")):
        raw = path.read_bytes()
        proof = json.loads(raw)
        if proof["revision"] != revision:
            stale.append({"proof": path.name, "reason": "proof_workspace_revision_mismatch"})
            continue
        for filename, digest in proof["proof"].items():
            file = (root / filename).resolve(strict=True)
            if file.parent != root or sha(file.read_bytes()) != digest:
                raise ValueError(f"Independent proof hash mismatch: {path.name}")
        current, previous = proof["current"]["matches"], proof["previous"]["matches"]
        if len(current) != 1 or len(previous) != 1:
            raise ValueError(f"Ambiguous independent proof identity: {path.name}")
        c, p = current[0], previous[0]
        if len(c["decisions"]) != 1 or len(p["decisions"]) != 1:
            raise ValueError(f"Ambiguous independent proof decision: {path.name}")
        oid = c["decisions"][0]["observation_id"]
        key = (proof["lot"], proof["page_ref"], oid)
        if key in proofs:
            raise ValueError("Duplicate independent proof occurrence")
        proofs[key] = dict(
            proof=path.name,
            proof_sha256=sha(raw),
            date=proof["date"],
            time=proof["time"],
            direction=proof["direction"],
            source_digest=proof["source_digest"],
            source_id=c["source_id"],
            source_payload_sha256=c["source_payload_sha256"],
            previous_source_id=p["source_id"],
            previous_source_payload_sha256=p["source_payload_sha256"],
            detail_payload_sha256=proof["current"]["detail_payload_sha256"],
            previous_detail_payload_sha256=proof["previous"]["detail_payload_sha256"],
            page_payload_sha256=proof["current"]["page_payload_sha256"],
            previous_page_payload_sha256=proof["previous"]["page_payload_sha256"],
        )
    return proofs, stale


def bind_pair(workspace, revision, lot, ref, sid, raw):
    """Read current/previous cached rows, source bindings, and document identity only."""
    with snapshot(workspace, revision) as db:
        current = db.execute(
            "SELECT doc,number,employee,payload FROM pages WHERE lot=? AND ref=?",
            (lot, ref),
        ).fetchone()
        if not current:
            return None, "missing_current_page"
        doc, number, employee, page_payload = current
        previous = (
            db.execute(
                "SELECT ref,employee,payload FROM pages WHERE lot=? AND doc=? AND number=?",
                (lot, doc, number - 1),
            ).fetchone()
            if isinstance(number, int) and number > 1
            else None
        )
        if not previous or not employee or previous[1] != employee:
            return None, "missing_previous_or_employee"
        prevref, _, prior_page_payload = previous
        doc_row = db.execute(
            "SELECT payload FROM documents WHERE lot=? AND id=?", (lot, doc)
        ).fetchone()
        details = dict(
            db.execute(
                "SELECT ref,payload FROM detail_projection WHERE lot=? AND ref IN (?,?)",
                (lot, ref, prevref),
            ).fetchall()
        )
        sources = db.execute(
            "SELECT id,ref,payload FROM sources WHERE lot=? AND ref IN (?,?) "
            "AND active=1 AND origin='ai' AND kind='ai'",
            (lot, ref, prevref),
        ).fetchall()
    if (
        not doc_row
        or len(details) != 2
        or len(sources) != 2
        or {r[1] for r in sources} != {ref, prevref}
    ):
        return None, "missing_or_ambiguous_source_or_detail"
    src_by_ref = {r[1]: r for r in sources}
    if src_by_ref[ref][0] != sid or sha(src_by_ref[ref][2]) != sha(raw):
        return None, "source_changed"
    prev_sid, _, prev_raw = src_by_ref[prevref]
    try:
        document = decode(doc_row[0])
        cur, prev = read_detail(details[ref]), read_detail(details[prevref])
        prior_payload = decode(prev_raw)
        prior = prior_payload["pages"][0]
        signature = _page_signature(cur)
        if (
            not signature
            or len(prior_payload["pages"]) != 1
            or prior_payload.get("schema") != "nursind.observations.v2"
            or document.get("document_id") != doc
            or document.get("source_digest") != signature[3]
            or signature[0] != doc
            or signature[2] != employee
            or cur.get("page_ref") != ref
            or prev.get("page_ref") != prevref
            or int(cur["page_record"]["page_no"]) != number
            or int(prev["page_record"]["page_no"]) != number - 1
        ):
            return None, "document_or_page_identity_mismatch"
    except (ValueError, KeyError, TypeError, IndexError, zlib.error):
        return None, "invalid_detail_or_document"
    return dict(
        current=cur,
        previous=prev,
        prior=prior,
        previous_page_ref=prevref,
        source_digest=signature[3],
        source_id=sid,
        source_payload_sha256=sha(raw),
        previous_source_id=prev_sid,
        previous_source_payload_sha256=sha(prev_raw),
        detail_payload_sha256=sha(details[ref]),
        previous_detail_payload_sha256=sha(details[prevref]),
        page_payload_sha256=sha(page_payload),
        previous_page_payload_sha256=sha(prior_page_payload),
        document_payload_sha256=sha(doc_row[0]),
    ), None


def ready_witness(workspace, revision, lot, result, pair):
    """The predecessor decision must still name a live READY entity with exact identity."""
    with snapshot(workspace, revision) as db:
        raw = db.execute(
            "SELECT payload FROM ready_projection WHERE lot=? AND ref=? AND entity_id=?",
            (lot, pair["previous_page_ref"], result["previous_ready_entity_id"]),
        ).fetchone()
    if not raw:
        return None
    try:
        witness = decode(raw[0])
        prior = result["previous_observation"]
        page = pair["previous"]
        record = page["page_record"]
        if (
            witness.get("event_ts", "")[:10] != prior["date"]
            or witness.get("event_time_hhmm") != prior["time"]
            or witness.get("event_kind") != prior["direction"]
            or witness.get("source_doc_json") != record.get("source_doc_json")
            or witness.get("source_file_id") != record.get("source_file_id")
            or witness.get("source_employee") != record.get("source_employee")
            or int(witness["source_page_no"]) != int(record["page_no"])
        ):
            return None
        return sha(raw[0])
    except (KeyError, ValueError, TypeError, zlib.error):
        return None


def classify_proof(result, known, bindings):
    """Confirmation is merely a reference to a previously sealed independent proof."""
    if known is None:
        return False
    if (known["date"], known["time"], known["direction"]) != (
        result["candidate_prior_date"],
        result["current_observation"]["time"],
        result["current_observation"]["direction"],
    ):
        return False
    fields = (
        "source_digest",
        "source_id",
        "source_payload_sha256",
        "previous_source_id",
        "previous_source_payload_sha256",
        "detail_payload_sha256",
        "previous_detail_payload_sha256",
        "page_payload_sha256",
        "previous_page_payload_sha256",
    )
    return all(known[key] == bindings[key] for key in fields)


def census(workspace, revision, *, proof_root=None, max_sources=16000, batch_size=100):
    """Bounded canonical-AI census, with periodic progress and no mutation API."""
    if revision < 0 or max_sources < 1 or not 1 <= batch_size <= 100:
        raise ValueError("Expected positive source limit and batch size 1..100")
    with progress_operation("Continuation shadow | source inventory") as progress:
        proofs, stale = load_proofs(proof_root, revision)
        with snapshot(workspace, revision) as db:
            lots = db.execute(
                "SELECT lot,count(*) FROM sources WHERE active=1 AND origin='ai' AND kind='ai' "
                "GROUP BY lot ORDER BY lot"
            ).fetchall()
        total = sum(count for _, count in lots)
        progress.finish(details=f"{total} canonical active AI records, {len(lots)} lots")
    candidates, counts, rejects, by_lot = [], collections.Counter(), collections.Counter(), {}
    seen_proofs, seen_sources = set(), set()
    with progress_operation(
        "Continuation shadow | existing source census", total=min(total, max_sources)
    ) as progress:
        for lot, _ in lots:
            stats = by_lot[lot] = collections.Counter()
            cursor = ""
            while counts["scanned_sources"] < max_sources:
                progress.set_activity(f"{lot} | reading next bounded batch")
                with snapshot(workspace, revision) as db:
                    batch = db.execute(
                        "SELECT id,ref,payload FROM sources WHERE lot=? AND active=1 AND origin='ai' "
                        "AND kind='ai' AND id>? ORDER BY id LIMIT ?",
                        (lot, cursor, min(batch_size, max_sources - counts["scanned_sources"])),
                    ).fetchall()
                if not batch:
                    break
                for sid, ref, raw in batch:
                    cursor = sid
                    if sid in seen_sources:
                        raise ValueError("Duplicate active source identity")
                    seen_sources.add(sid)
                    counts["scanned_sources"] += 1
                    stats["scanned_sources"] += 1
                    progress.set_activity(
                        f"{lot} | candidate evaluation; {len(candidates)} signatures"
                    )
                    try:
                        source = decode(raw)
                        reading = source["pages"][0]
                        if (
                            source.get("schema") != "nursind.observations.v2"
                            or len(source["pages"]) != 1
                            or reading.get("page_ref") != ref
                        ):
                            rejects["noncanonical_source"] += 1
                            continue
                        if not leading(reading):
                            continue
                        counts["leading_exit_sources"] += 1
                        stats["leading_exit_sources"] += 1
                        pair, why = bind_pair(workspace, revision, lot, ref, sid, raw)
                        if not pair:
                            rejects[why] += 1
                            continue
                        cur, prev, prior = (pair[key] for key in ("current", "previous", "prior"))
                        result, why = propose(cur, prev, reading, prior)
                        if result is None:
                            rejects[why] += 1
                            continue
                        witness_sha = ready_witness(workspace, revision, lot, result, pair)
                        if not witness_sha:
                            rejects["previous_ready_witness_missing_or_changed"] += 1
                            continue
                        result["previous_ready_entity_payload_sha256"] = witness_sha
                        bindings = {
                            k: v
                            for k, v in pair.items()
                            if k not in ("current", "previous", "prior")
                        }
                        key = lot, ref, result["current_observation_id"]
                        known = proofs.get(key)
                        if classify_proof(result, known, bindings):
                            result["disposition"] = "INDEPENDENT_CONFIRMED_IN_SEALED_PROOF"
                            result["verified_proof"] = known
                            seen_proofs.add(key)
                            category = "known_verified_examples"
                        else:
                            category = "machine_candidates_only"
                            if known:
                                result["proof_blocker"] = "independent_proof_bindings_changed"
                        counts[category] += 1
                        stats[category] += 1
                        result.update(
                            bindings,
                            lot=lot,
                            page_ref=ref,
                            layout=cur["geometry"],
                            previous_layout=prev["geometry"],
                            production_action=None,
                        )
                        candidates.append(result)
                    except (KeyError, TypeError, IndexError, zlib.error, json.JSONDecodeError):
                        rejects["invalid_source_or_detail"] += 1
                    finally:
                        progress.advance()
                if len(batch) < batch_size:
                    break
            LOG.info(
                "%s | scanned=%d leading=%d machine_hold=%d known=%d",
                lot,
                stats["scanned_sources"],
                stats["leading_exit_sources"],
                stats["machine_candidates_only"],
                stats["known_verified_examples"],
            )
            if counts["scanned_sources"] >= max_sources:
                break
        # Revision changed since any read means no result (even if data overlap is small).
        with snapshot(workspace, revision):
            pass
        complete = counts["scanned_sources"] == total
        progress.finish(
            status="success" if complete else "partial",
            details=f"scanned={counts['scanned_sources']}/{total}, "
            f"HOLD={counts['machine_candidates_only']}, known={counts['known_verified_examples']}",
        )
    return dict(
        schema=SCHEMA,
        start_revision=revision,
        end_revision=revision,
        expected_source_count=total,
        counts=dict(counts),
        complete_source_census=complete,
        by_lot={k: dict(v) for k, v in by_lot.items()},
        rejections=dict(rejects),
        stale_proofs=stale,
        known_proofs_not_detected=[v for k, v in proofs.items() if k not in seen_proofs],
        candidates=candidates,
        production="none",
        usage="PREVIOUS_AI_REVIEW_DIAGNOSTIC_ONLY",
        operational_eligible_count=0,
        recovery_eligible_count=0,
        corrective_parse_eligible_count=0,
        review_eligible_count=0,
        gap_closure_eligible_count=0,
    )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace", type=pathlib.Path, required=True)
    parser.add_argument("--expected-revision", type=int, required=True)
    parser.add_argument("--out", type=pathlib.Path, required=True)
    parser.add_argument("--proof-root", type=pathlib.Path)
    parser.add_argument("--max-sources", type=int, default=16000)
    parser.add_argument("--batch-size", type=int, default=100)
    parser.add_argument("--verbose", action="store_true")
    parser.add_argument(
        "--json", action="store_true", help="Emit full machine-readable report on stdout"
    )
    args = parser.parse_args(argv)
    setup_logging(args.verbose)
    started = time.monotonic()
    if args.out.exists():
        LOG.error("Output already exists; choose a fresh diagnostic report path")
        return 2
    try:
        report = census(
            args.workspace,
            args.expected_revision,
            proof_root=args.proof_root,
            max_sources=args.max_sources,
            batch_size=args.batch_size,
        )
        args.out.parent.mkdir(parents=True, exist_ok=True)
        # Exclusive output: cannot replace existing artifacts or the Workspace.
        with args.out.open("xb") as f:
            f.write(canonical(report) + b"\n")
    except (OSError, sqlite3.Error, ValueError) as exc:
        LOG.error("Continuation shadow failed: %s", exc)
        return 2
    c = report["counts"]
    status = "complete" if report["complete_source_census"] else "partial"
    LOG.info(
        "Continuation shadow | %s | %.1fs | report=%s", status, time.monotonic() - started, args.out
    )
    if args.json:
        print(canonical(report).decode("utf-8"))
    else:
        print(
            f"Continuation shadow: {status}; scanned={c.get('scanned_sources', 0)}, "
            f"machine HOLD={c.get('machine_candidates_only', 0)}, "
            f"known={c.get('known_verified_examples', 0)}; report={args.out}"
        )
    return 0 if report["complete_source_census"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
