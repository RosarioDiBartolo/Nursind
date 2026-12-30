"""Only exact, sealed history and independently bound targets narrow a lot hold."""
import json
import sqlite3
from contextlib import closing

import pytest

from core.pipeline.fingerprints import fingerprint
from core.workspace.detached_history_scope import ACTION, ROLLBACK, detached_snapshot
from core.workspace.page_state_storage import history_context, source_history


@pytest.mark.parametrize("change", ["none", "alias", "new", "drift", "rollback",
                                     "direct", "bad_seal", "unbound", "unknown", "changed_pdf"])
def test_scoped_history(change):
    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript("""
        CREATE TABLE changes(revision,action,lot,detail);
        CREATE TABLE sources(lot,ref,id,kind,origin);
        CREATE TABLE detached_sources(id,lot,generation,reason,payload);
        """)
        src = dict(kind="review", ref="old", payload={"evidence": "original"})
        db.execute("INSERT INTO detached_sources VALUES('s','lot','g','changed',?)", (json.dumps(src),))
        rows = detached_snapshot(db, "lot")
        proof = dict(row_digest=fingerprint(rows[0]), source_id="s", generation="g",
                     evidence="original", sha="pdf", page=1)
        number = 1 if change == "alias" else 2
        data = dict(lot="lot", revision=2, inventory=fingerprint(rows), proofs=[proof],
                    targets=[["candidate", "pdf", number]])
        data["digest"] = fingerprint(data) if change != "bad_seal" else "invalid"
        db.execute("INSERT INTO changes VALUES(2,?,'lot',?)", (ACTION, json.dumps(data)))
        if change == "new":
            db.execute("INSERT INTO detached_sources VALUES('t','lot','g','changed',?)", (json.dumps(src),))
        if change == "drift":
            db.execute("UPDATE detached_sources SET reason='different'")
        if change == "rollback":
            db.execute("INSERT INTO changes VALUES(3,?,'lot','{}')", (ROLLBACK,))
        if change == "direct":
            db.execute("INSERT INTO sources VALUES('lot','candidate','s2','review','manual')")
        history = source_history(db, "lot")
        assert history.get(None) and history["old"]
        ref = "other" if change == "unbound" else "candidate"
        sha = "new" if change == "changed_pdf" else "pdf"
        row = dict(ref=ref, source_sha256=sha, page=number)
        archive = {} if change == "unknown" else {
            ref: ("SCOPED_INVENTORY_NONINTERSECTION_ONLY", sha, number, [])}
        context = history_context(history, archive, row)
        assert context["history_protected"] == (change == "direct")
        assert (context["history_scope"] == "scoped_nonintersection") == (change == "none")
