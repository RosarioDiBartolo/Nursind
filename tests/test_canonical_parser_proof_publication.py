"""Exercise source-bound proof preparation and publication on a migrated clone."""
from copy import deepcopy

from core.pipeline.fingerprints import fingerprint
from core.semantic import convert
from core.workspace.page_state_migration import reconcile_shadow
from core.workspace.parsed import active
from core.workspace.parser_gap_admission import apply_prepared, make_manifest, prepared, ready_rows
from core.workspace.parser_gap_proofs import FIELD, METHODS, SCHEMA, page_preimage
from core.workspace.projection import build_document
from core.workspace.protected_scoped_parser import (
    _decode_projection, _projection_map, projection_digests, source_rows_digest,
)
from core.workspace.scoped_parser import SCHEMA as SCOPE_SCHEMA, _page_projections
from core.workspace.store import Workspace, dump
from test_parser_gap_proofs import seal
from test_semantic_pipeline import publish, publish_parsed


def _packet(page, lot, revision):
    ref = page["page_ref"]
    event = next(e for e in page["entities"] if e["type"] == "event"
                 and e["value"]["event_time_hhmm"] == "14:00")
    anchor = event["anchor"]
    words = {w["word_index"]: w for w in page["integration_context"]["spatial_context"]["words"]}
    gap = next(g for g in page["gaps"] if g.get("ocr_evidence", {}).get("text") == "U14:00")
    date, time, direction = "2020-11-12", "14:00", "U"
    original = dict(visual=dict(verdict="VISUAL_EXACT_MISSING", operation="PROPOSE_CREATE_POSITION_ONLY",
                                word_index=30, ref=ref, candidate_date=date,
                                candidate_time=time, candidate_direction=direction))
    witness = seal(dict(event_id=event["id"], event_sha=fingerprint(event), anchor_sha=fingerprint(anchor),
                        clock=30, day=10, line_id="l1", bbox=anchor["boxes"][0], date=date, time=time,
                        direction=direction, printed_day="12", raw_day_ocr="12", day_line_verified=True,
                        clock_word_sha=fingerprint(words[30]), day_word_sha=fingerprint(words[10]),
                        activation_receipt_sha256="2"*64, original_proof_sha256="3"*64,
                        proof_kind="legacy_visual_literal", original_proof=original,
                        original_proof_digest=fingerprint(original),
                        activation_event=dict(new_ts=event["value"]["event_ts"], time=time,
                                              direction=direction, anchor_digest=fingerprint(anchor))),
                   "witness_id")
    proof = dict(gap_id=gap["gap_id"], gap_type=gap["type"], gap_reason=gap["reason"],
                 old_gap_sha=fingerprint(gap), exact_gap_anchor=gap["anchor"],
                 integration_target=gap.get("integration_target"), depends_on=gap["depends_on"],
                 resolved_by=[event["id"]], resolution_method=METHODS[gap["type"]])
    return seal(dict(schema=SCHEMA, publication="PARSER_PROOF_ONLY", lot=lot, admitted_revision=revision,
                     activation_receipt_sha256="2"*64, page_ref=ref,
                     source_digest=page["page_record"]["source_digest"],
                     layout_revision=page["geometry"]["layout_revision"],
                     page_preimage_sha=page_preimage(page), witnesses=[witness], proofs=[proof]), "packet_id")


def test_guarded_parser_proof_preserves_seals_and_unselected_projection(tmp_path, monkeypatch):
    monkeypatch.setattr(convert, "ocr_issues", lambda *_: [
        dict(reason="low_confidence_date_or_clock", word_indices=[10], line_id="l1", text="12", confidence=35),
        dict(reason="low_confidence_date_or_clock", word_indices=[30], line_id="l1", text="U14:00", confidence=40),
    ])
    root = tmp_path / "artifacts"
    publish(root, resolved=True, page_count=2, word_line_ids=True, source_digest="1"*64)
    publish_parsed(root)
    ws = Workspace(tmp_path / "proof-shadow.sqlite")
    ws.initialize()
    lot = "lot"
    ws.import_lot(lot, root)
    revision = ws.pages(lot)["revision"]
    ledger = dict(schema="nursind.delivery_review_history_scope.v1", revision=revision, records=[])
    reconcile_shadow(ws.path, revision, ledger, tmp_path / "proof-report.json")

    with ws.transaction(write=True) as db:
        old = active(db, lot)
        key, = old["document_hashes"]
        original, = ws._baseline(db, lot, key, parsed=old)[0]
        ref, sibling = (page["page_ref"] for page in original["pages"])
        # This fixture represents a prior protected parser origin on the target.
        descriptor = dict(parser_version="1", code_fingerprint="1"*64, calendar_year=2026, engines={})
        run = dict(descriptor, config={}, status="complete", run_id="fixture",
                   parser_fingerprint=fingerprint([descriptor, {}]))
        previous_generation, previous_revision = "prior", "prior_parser"
        digest = old["document_hashes"][key]
        receipt = dict(previous_generation=previous_generation, previous_digest="2"*64,
                       digest=digest, input_fingerprint="3"*64, run=run, patch="fixture",
                       parse=[ref], reuse=[sibling])
        scope = dict(schema=SCOPE_SCHEMA, documents={key: receipt}, base_generation=previous_generation,
                     predecessor_generation=previous_generation, predecessor_parser_revision=previous_revision)
        old.update(scoped_parser=scope, parser_revision=fingerprint([previous_revision, scope]))
        old["generation"] = fingerprint([SCOPE_SCHEMA, previous_generation, old["parser_revision"], old["document_hashes"]])
        db.execute("UPDATE lots SET manifest=? WHERE id=?", (dump(old), lot))

        before = _page_projections(db, lot, (ref, sibling))
        page = _decode_projection(before[ref])[0]["page"]
        packet = _packet(page, lot, revision)
        candidate = deepcopy(original)
        candidate["pages"][0]["integration_context"][FIELD] = [packet]
        candidate_manifest = make_manifest(old, key, candidate, [packet], "5"*64)
        projected = build_document(lot, candidate, candidate_manifest, [])
        projected_map = _projection_map(projected)
        dry = dict(document=key, old_generation=old["generation"], old_document_digest=digest,
                   source_rows_digest=source_rows_digest(db, lot, key),
                   candidate_document_digest=fingerprint(candidate),
                   ready_projection_sha=fingerprint(sorted(ready_rows(db, lot, key))), pages={})
        for i, ident in enumerate((ref, sibling)):
            dry["pages"][ident] = {
                "before": projection_digests(*_decode_projection(before[ident]), original["pages"][i]),
                "after": projection_digests(*_decode_projection(projected_map[ident]), candidate["pages"][i]),
            }
        source_digest = source_rows_digest(db, lot)
        item = prepared(ws, db, lot, [packet], dry, lot_source_digest=source_digest)
        apply_prepared(ws, db, item)
        ws._record(db, "protected_parser_gap_proof_metadata", lot)
        after = _page_projections(db, lot, (ref, sibling))
        assert after[sibling] == before[sibling]
        assert item["counts"]["covered"] == 1
        assert ready_rows(db, lot, key) == item["ready"]
        assert source_rows_digest(db, lot) == source_digest
    effective = ws.page(lot, ref)["page"]
    target, = [g for g in effective["gaps"] if g["gap_id"] == packet["proofs"][0]["gap_id"]]
    assert target["status"] == "COVERED"
    row = next(r["detail"] for r in ws.pages(lot)["rows"] if r["ref"] == ref)
    assert row["page_state"] == "REVIEW_REQUIRED" and row["coverage_basis"] == "unknown"
