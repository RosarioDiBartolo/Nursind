"""Replay a sealed zero-inventory cohort in memory. Never publish or change page state."""
from collections import Counter, defaultdict
from hashlib import sha256
import json
import re
import zlib

from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation
from core.workspace import saved_coverage_io
from core.workspace.administrative_zero import control, currency_control, statement


_KEY = re.compile(r"[a-f0-9]{64}-[1-9][0-9]*")
_SHA = re.compile(r"[a-f0-9]{64}")
_VETO = """revision_statuses history_protected manual_reviewed manual_closed
manual_classification independent_coverage_confirmed diagnostic_only geometry_gap_ids
residual_gaps review_evidence ai_review_receipt_sha""".split()


def _need(condition):
    if not condition:
        raise ValueError("unverified administrative cohort")


def key_pin(keys):
    return sha256("\n".join(sorted(keys)).encode()).hexdigest()


def scope_pin(revision, population, candidates, controls, excluded, reviewed_pdfs, *,
              euro=False, leave_hours=False, second_currency=False, currency_controls=None):
    """Pin inputs independently of the surface receipts. Protect both populations."""
    _need(type(euro) is bool and type(leave_hours) is bool)
    _need(type(second_currency) is bool)
    data = [revision, key_pin(population), candidates, controls, key_pin(excluded), key_pin(reviewed_pdfs)]
    if euro:
        data.append("euro")
    if leave_hours:
        data.append("leave_hours")
    if second_currency:
        _need(euro and leave_hours and isinstance(currency_controls, dict) and currency_controls)
        data.extend(("second_currency", currency_controls))
    else:
        _need(currency_controls is None)
    return fingerprint(data)


def _receipt(key, layout, receipt):
    _need(receipt["key"] == key and receipt["layout"] == layout
          and type(receipt["glyphs"]) is int and receipt["glyphs"] > 0
          and type(receipt["paths"]) is int and receipt["paths"] >= 0
          and len(receipt["frames"]) == 3 and all(_SHA.fullmatch(x) for x in receipt["frames"]))


def _snapshot(db, revision, selected):
    _need(db.execute("PRAGMA query_only").fetchone()[0] == 1
          and int(db.execute("SELECT value FROM metadata WHERE key='revision'").fetchone()[0]) == revision)
    refs = defaultdict(list)
    for lot, document, digest in db.execute(
            "SELECT lot,id,json_extract(payload,'$.source_digest') FROM documents WHERE lot NOT GLOB ':parse:*'"):
        for ref, number in db.execute("SELECT ref,number FROM pages WHERE lot=? AND doc=?", (lot, document)):
            key = f"{digest}-{number}"
            if key in selected:
                refs[key].append((lot, ref))
    _need(set(refs) == selected and all(len(v) == 1 for v in refs.values()))
    out = {}
    for key, (ref,) in refs.items():
        for table in ("sources", "canonical_review_history", "ready_projection"):
            _need(not db.execute(f"SELECT 1 FROM {table} WHERE lot=? AND ref=?", ref).fetchone())
        (raw,), = db.execute("SELECT payload FROM explorer_projection "
                             "WHERE lot=? AND ref=? AND stage='effective'", ref)
        row = json.loads(raw)
        _need(key == f"{row['source_sha256']}-{row['page']}" and row["employee_id"]
              and row["history_scope"] == "unknown" and row["review_status"] == "not_reviewed"
              and row.get("review_history_present") is False
              and type(row["events"]) is int and row["events"] == 0
              and row["page_state"] == "EXCLUDED" and row["page_state_reason"] == "not_attendance"
              and row["coverage_reason"] == "independent_whole_page_evidence_missing"
              and not any(row.get(name) for name in _VETO))
        out[key] = ref, row["employee_id"], fingerprint(row)
    return out


def _bound_page(db, key, reference, expected_layout):
    (lot, ref), owner, _ = reference
    _, raw = saved_coverage_io.detail(db, (lot, ref))
    page = json.loads(zlib.decompress(raw))["page"]
    record, context, geometry = page["page_record"], page["integration_context"], page["geometry"]
    layout, diagnostics = context["spatial_context"], page["diagnostics"]
    _need(page["page_ref"] == ref and record["source_employee_id"] == owner
          and all(key == f"{part['source_digest']}-{part['page_no']}" and part["page_ref"] == ref
                  and not part.get("source_mismatch") for part in (context["page"], record))
          and diagnostics["signals"]["native_text"] is True and not record.get("parse_error")
          and record.get("extraction_method") != "ocr"
          and diagnostics["layout_revision"] == geometry["layout_revision"] == fingerprint(layout) == expected_layout
          and all(geometry.get(f) == layout.get(f) for f in ("rotation_ccw", "width", "height"))
          and str(layout["page_no"]) == key[65:] and not context.get("protected_events")
          and not context.get("row_dates") and not any(e["type"] == "event" for e in page["entities"])
          and all(str(record[f]) == "0" for f in ("events_extracted", "events_dropped_missing_year_month",
                                                 "candidate_punches", "unmatched_punches", "uncertain_signals")))
    return layout, context["period"], f"{int(record['page_year']):04}-{int(record['page_month']):02}"


def _enough(population, owner):
    other = {(pdf, user) for pdf, user in population if user != owner}
    return len({pdf for pdf, _ in other}) >= 2 and len({user for _, user in other}) >= 2


def _corroborated(signatures, form, owner):
    return all(_enough(signatures[form.signature, role], owner) for role in (None, *form.partial_blanks))


def _price_level(tariffs, price, owner, first=None):
    unit, amount, outside_clock = price
    pair = (first, unit) if first else unit
    if not _enough(tariffs[pair, None], owner):
        return None
    if outside_clock:
        return "outside_clock"
    return "repeated" if _enough(tariffs[pair, amount], owner) else "unit_and_position"


def replay(db, *, revision, population, candidates, controls, excluded, reviewed_pdfs,
           expected_scope, receipts, expected_receipts, euro=False, leave_hours=False,
           second_currency=False, currency_controls=None):
    """Require preauthorized inputs and independent pins. Only selected layouts are read."""
    keys, support = set(candidates), set(controls)
    extra = currency_controls if currency_controls is not None else {}
    _need(isinstance(extra, dict))
    selected = keys | support | set(extra)

    def check_inputs():
        _need(keys and support and set(receipts) == keys == set(candidates) and support == set(controls)
              and selected == keys | support | set(extra)
              and selected <= set(population) and not selected.intersection(excluded)
              and not {key[:64] for key in selected}.intersection(reviewed_pdfs)
              and not {key[:64] for key in keys}.intersection(key[:64] for key in support)
              and not {key[:64] for key in extra}.intersection(key[:64] for key in keys | support)
              and all(_KEY.fullmatch(k) and _SHA.fullmatch(v) for k, v in (candidates | controls | extra).items())
              and expected_scope == scope_pin(revision, population, candidates, controls, excluded,
                                              reviewed_pdfs, euro=euro, leave_hours=leave_hours,
                                              second_currency=second_currency, currency_controls=currency_controls)
              and expected_receipts == fingerprint(receipts))
        for k in keys:
            _receipt(k, candidates[k], receipts[k])

    with progress_operation("Administrative sheets | preflight", interval=10) as progress:
        check_inputs()
        snapshot = _snapshot(db, revision, selected)
        progress.phase("Administrative sheets | disjoint controls", total=len(support) + len(extra))
        signatures = defaultdict(set)
        tariffs = defaultdict(set)
        for key in sorted(support):
            layout, current, previous = _bound_page(db, key, snapshot[key], controls[key])
            # Context is a veto only. The period always comes from the printed form.
            witness = control(layout, euro=euro, leave_hours=leave_hours)
            _need(current == previous == witness.period)
            for role in (None, *witness.partial_blanks):
                signatures[witness.signature, role].add((key[:64], snapshot[key][1]))
            if witness.currency:
                unit, amount, outside_clock = witness.currency
                owner = (key[:64], snapshot[key][1])
                tariffs[unit, amount].add(owner)
                if outside_clock:
                    tariffs[unit, None].add(owner)
            progress.advance()
        for key in sorted(extra):
            layout, current, previous = _bound_page(db, key, snapshot[key], extra[key])
            period, first, second = currency_control(layout)
            _need(current == previous == period)
            owner = (key[:64], snapshot[key][1])
            pair = first[0], second[0]
            tariffs[pair, second[1]].add(owner)
            if first[2] and second[2]:
                tariffs[pair, None].add(owner)
            progress.advance()
        progress.phase("Administrative sheets | whole-page evidence", total=len(keys))
        results, holds = {}, Counter()
        for key in sorted(keys):
            layout, current, previous = _bound_page(db, key, snapshot[key], candidates[key])
            _need(receipts[key]["glyphs"] == sum(len(w["text"]) for w in layout["words"]))
            try:
                form = statement(layout, euro=euro, leave_hours=leave_hours, second_currency=second_currency)
            except ValueError as exc:
                holds[str(exc)] += 1
            else:
                owner = snapshot[key][1]
                first = _price_level(tariffs, form.currency, owner) if euro else None
                second = (_price_level(tariffs, form.second_currency, owner, form.currency[0])
                          if second_currency else None)
                if form.period != current or form.period != previous:
                    holds["period_conflict"] += 1
                elif not _corroborated(signatures, form, owner):
                    holds["insufficient_controls"] += 1
                elif euro and not first:
                    holds["currency_controls"] += 1
                elif second_currency and not second:
                    holds["second_currency_controls"] += 1
                else:
                    results[key] = dict(rows=form.rows, blank_partial=len(form.partial_blanks),
                                        signature=form.signature, surface=fingerprint(receipts[key]))
                    if euro:
                        results[key]["currency"] = first
                    if second_currency:
                        results[key]["second_currency"] = second
            progress.advance()
        progress.phase("Administrative sheets | verify read-only snapshot")
        _need(_snapshot(db, revision, selected) == snapshot)
        check_inputs()
        _need(len(results) + holds.total() == len(keys))
        progress.finish(details=f"RAM | matched={len(results)} held={holds.total()} controls={len(controls) + len(extra)}")
        return dict(matched=results, held=dict(holds), keys=key_pin(results),
                    pin=fingerprint([expected_scope, expected_receipts, results, dict(holds)]))
