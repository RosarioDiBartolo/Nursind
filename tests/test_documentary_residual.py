import json
import os
from pathlib import Path

import pytest

from core.pipeline.fingerprints import fingerprint
from core.workspace.documentary_page_coverage import (
    HOLD_SCOPE, SCHEMA, assess_documentary_page, bind_documentary_receipt, document_receipts,
)
from test_historical_review_coverage import LOT, REF, ai_fixture


def case():
    row, detail, _, _ = ai_fixture()
    page = detail["page"]
    row.update(page=1, source_sha256="a"*64, events=1)
    literal = ("2021-01-03", "08:00", "E")
    keys = [["a"*64, 1, "l1", 1, 2], ["a"*64, 1, "l2", 3, 4]]
    reason = "printed_repetition_shortfall"
    issue = dict(reason=reason, evidence_sha256="a"*64, literal=list(literal),
                 position_keys=keys, position_ids=list(map(fingerprint, keys)),
                 boxes=[[.1, .1, .2, .2], [.1, .3, .2, .4]])
    proof = dict(schema=SCHEMA, lot=LOT, ref=REF, page_no=1, source_digest="a"*64,
                 keys=["x", "y"], page_sha=fingerprint(page), scope=HOLD_SCOPE,
                 report_sha256="e"*64, inventory_sha256="b"*64, proof_row_sha256="f"*64,
                 unresolved=[reason], issue=issue, occurrences_sha=fingerprint({"e1": literal}))
    return proof, page, row


@pytest.mark.parametrize("bad", ["box", "id", "word", "pdf", "minute", "page"])
def test_double_print_requires_distinct_positions(bad):
    proof, page, row = case()
    issue = proof["issue"]

    def check():
        return assess_documentary_page(proof, LOT, REF, page, ["x", "y"], row)

    assert check()["withdraw_publication"]
    if bad == "box":
        issue["boxes"][1] = issue["boxes"][0]
    if bad == "id":
        issue["position_ids"][0] = "b"*64
    if bad in ("word", "pdf", "page"):
        pos = issue["position_keys"][1]
        if bad == "word":
            pos[3] = 2
        elif bad == "pdf":
            pos[0] = "c"*64
        else:
            pos[1] = 2
        issue["position_ids"][1] = fingerprint(pos)
    if bad == "minute":
        issue["literal"][1] = "08:02"
    assert check() is None


@pytest.mark.parametrize("index", range(5))
def test_documentary_residual_clone(tmp_path, index):
    import zlib
    from core.workspace.documentary_additions import verify
    from core.workspace.documentary_addition_storage import clone_document
    from core.workspace.store import Workspace

    manifest = os.environ.get("NURSIND_DOCUMENTARY_RESIDUAL")
    if not manifest:
        pytest.skip("External register receipts not configured")
    batch = json.loads(Path(manifest).read_bytes())
    verify(batch)
    item = batch["cases"][index]
    receipt = item["receipt"]
    lot, ref = receipt["lot"], receipt["ref"]
    doc = ref.rsplit("#p", 1)[0]
    ws = Workspace(tmp_path / "scope.sqlite")
    clone_document(Path("runs/.workspace.sqlite"), ws.path, lot, doc)
    with ws.transaction(write=True) as db:
        source_rows = ws._sources(db, lot, doc)
        assert fingerprint(source_rows) == item["sources"]
        before = list(db.execute("SELECT * FROM ready_projection WHERE lot=? AND ref=?", (lot, ref)))
        bind_documentary_receipt(db, receipt, {item["digest"]})
        assert document_receipts(db, lot, doc)[lot, ref] == receipt
        result = ws._compose(db, lot, doc=doc)
        ws._project(db, lot, result)
        row = json.loads(db.execute("SELECT payload FROM explorer_projection WHERE lot=? AND ref=? "
                                    "AND stage='effective'", (lot, ref)).fetchone()[0])
        assert row["page_state"] == item["expected"]
        assert row["diagnostic_only"] and not row["operational_queue_eligible"]
        assert not row["manual_reviewed"]
        assert before == list(db.execute("SELECT * FROM ready_projection WHERE lot=? AND ref=?", (lot, ref)))
        assert source_rows == ws._sources(db, lot, doc)
        if item["expected"] == "READY":
            assert row["independent_coverage_confirmed"]
            page = json.loads(zlib.decompress(db.execute(
                "SELECT payload FROM detail_projection WHERE lot=? AND ref=?", (lot, ref)).fetchone()[0]))["page"]
            for altered in ({}, dict.fromkeys(receipt["excluded_copies"], "x"*64)):
                invalid = dict(receipt, excluded_copies=altered)
                assert assess_documentary_page(invalid, lot, ref, page, receipt["keys"], row) is None
        else:
            assert row["coverage_reason"] == "printed_repetition_shortfall"
            assert not row["published_delivery"] and not row["independent_coverage_confirmed"]
