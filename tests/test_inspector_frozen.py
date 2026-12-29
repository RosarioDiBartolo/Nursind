import json
import sqlite3
from contextlib import closing

from api.inspector_frozen import PRODUCER, frozen
from core.pipeline.fingerprints import fingerprint
from core.workspace.e2 import storage


def test_frozen_selection_seals_and_no_writes(tmp_path, monkeypatch):
    root = tmp_path / "OP-E2-W"
    root.mkdir()
    path = root / "results.sqlite"
    progress = dict(producer=PRODUCER, revision=3563, counts=dict(computed=1),
                    totals=dict(refs=1, PROTECTED=37), documents=1, total=3)
    (root / "progress.json").write_text(json.dumps(progress))
    reading = dict(ref="doc#p4", lot="lot", page=4, source_sha256="sha", workspace_revision=3563,
                   status="AVAILABLE", layout_revision="M", receipt_sha256="receipt")
    row = dict(ref="doc#p4", lot="lot", page=4, sha="sha", doc="doc", diagnostic=False)
    trace = dict(frame="M", searches={"NOT_SEARCHED": 3}, reasons=[], rows=1, gaps=[], regions=[])
    page = dict(page=4, diagnostic=False, traces=dict(medium=trace),
                medium=dict(receipt_sha256="receipt", previous_layout="L", layout="M"),
                proposals=[dict(stamp=["2021-02-26", "20:32", "E"], status="HOLD",
                                evidence=dict(medium=[dict(frame="M", boxes=[[0, 0, 1, 1]])]))])
    record = dict(key=fingerprint(["lot", "doc"]), revision=3563, producer=PRODUCER,
                  dep=fingerprint(["a", "b"]), state="a", source="b", rows=[row],
                  pages=[page], status="HOLD", summary={})
    with closing(sqlite3.connect(path)) as db:
        storage.init(db)
        storage.save(db, record)
        original = storage.read

        def verify(conn, key):
            assert conn.execute("pragma query_only").fetchone()[0] == 1
            return original(conn, key)

        monkeypatch.setattr(storage, "read", verify)
        before = path.read_bytes()
        def get(**changes):
            return frozen(tmp_path, dict(reading, **changes), "L")
        result = get()
        assert result["status"] == "FROZEN" and result["progress"]["PROTECTED"] == 37
        assert result["traces"][0]["candidates"][0]["boxes"]
        assert get(workspace_revision=3564)["status"] == "STALE"
        assert get(ref="alias#p4")["status"] == "PENDING"
        assert get(source_sha256="wrong")["status"] == "UNAVAILABLE"
        assert not get(receipt_sha256="wrong")["traces"][0]["candidates"][0]["boxes"]
        assert path.read_bytes() == before
        storage.save(db, dict(record, producer="wrong"))
        assert "traces" not in get()
        page["diagnostic"] = True
        storage.save(db, record)
        assert get()["status"] == "PROTECTED" and "traces" not in get()
        with db:
            db.execute("update results set seal='wrong'")
        assert get()["status"] == "UNAVAILABLE"
