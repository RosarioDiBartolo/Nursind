import json
import zlib

from core.pipeline.fingerprints import fingerprint
from core.workspace.canonical_projection_materializer import document_state_rows
from test_coverage_assessment_shadow import manual_fixture, fixture, LOT, REF, REV


def result(page, row):
    return {
        "document": "D",
        "rows": [
            (LOT, REF, "effective", json.dumps(row), 1, 0, 0, 0),
            (LOT, REF, "parsed", json.dumps({"state": "READY"}), 1, 0, 0, 0),
        ],
        "details": [(LOT, REF, zlib.compress(json.dumps({"page": page}).encode()))],
        "ready": [(LOT, REF, "e1", "event")],
        "timings": {},
    }


def test_materialize_preserves_event_stream_and_details():
    page, _, row, source = manual_fixture()
    original = result(page, row)
    updated = document_state_rows(original, [source], ("c" * 64, "d" * 64), REV)
    assert updated["ready"] is original["ready"] and updated["details"] is original["details"]
    effective = json.loads(updated["rows"][0][3])
    parsed = json.loads(updated["rows"][1][3])
    assert effective["page_state"] == "READY" and effective["coverage_basis"] == "user_attested"
    assert effective["diagnostic_only"] and not effective["operational_queue_eligible"]
    assert parsed["page_state"] == "REVIEW_REQUIRED" and parsed["diagnostic_only"]
    assert updated["rows"][0][4:] == original["rows"][0][4:]


def test_preview_never_inherits_different_profile_attestation():
    page, _, row, source = manual_fixture()
    original = result(page, row)
    updated = document_state_rows(original, [source], None, REV)
    assert json.loads(updated["rows"][0][3])["page_state"] == "REVIEW_REQUIRED"
    assert json.loads(updated["rows"][0][3])["diagnostic_only"]


def test_independent_receipt_exact_projection_binding():
    page, _, receipt = fixture()
    row = dict(state="READY", delivery_gap=False, delivery_counts={}, events=1)
    original = result(page, row)
    args = dict(
        approved_receipts={(LOT, REF): receipt}, approved_receipt_digests={fingerprint(receipt)}
    )
    valid = document_state_rows(original, [], ("c" * 64, "d" * 64), REV, **args)
    assert json.loads(valid["rows"][0][3])["coverage_basis"] == "independent_whole_page"
    stale = document_state_rows(original, [], ("c" * 64, "e" * 64), REV, **args)
    assert json.loads(stale["rows"][0][3])["page_state"] == "REVIEW_REQUIRED"
    revoked = document_state_rows(
        original, [], ("c" * 64, "d" * 64), REV, approved_receipts=args["approved_receipts"]
    )
    assert json.loads(revoked["rows"][0][3])["page_state"] == "REVIEW_REQUIRED"
