"""M4 isolated bridge acceptance: staged API, exact seals and zero operational writes."""

from pathlib import Path
import json
import sqlite3
import zlib

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api.punch_coverage_shadow import configured_router
from core.pipeline.fingerprints import fingerprint, file_digest
from core.punch_coverage import coordinator as c
from core.punch_coverage.contract import Identity, POLICY, SCHEMA
from core.punch_coverage.integration import bridge as b
from core.punch_coverage.validation import validate
from test_punch_coverage_coordinator import fixture, VERSION

LOT = "Blocco test/lot/artifacts"
REF = "runs/Blocco test/lot/artifacts/documents/docs/sample.json#p1"
PARSER = dict(run_id="run-old", parser_version="1", parser_fingerprint="b" * 64)


def dump(value):
    return json.dumps(value, separators=(",", ":"))


def write(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(dump(value), encoding="utf-8")
    return path


@pytest.fixture
def setup(tmp_path):
    runs = tmp_path / "runs"
    runs.mkdir()
    p = fixture(tmp_path)
    src = runs / "sources" / (p.identity.source_digest + ".pdf")
    src.parent.mkdir()
    src.write_bytes(p.source.read_bytes())
    identity = Identity(
        fingerprint([LOT, REF]),
        p.identity.source_digest,
        p.identity.layout_revision,
        1,
        0,
        400,
        200,
    )
    page = dict(
        page_ref=REF,
        geometry=dict(
            width=400,
            height=200,
            rotation_ccw=0,
            coordinate_space=identity.coordinate_frame,
            layout_revision=identity.layout_revision,
        ),
        quality=dict(functional_state="READY"),
        integration_context=dict(
            page=dict(
                page_ref=REF, page_no=1, source_digest=identity.source_digest, parser_run=PARSER
            ),
            spatial_context=p.layout,
        ),
    )
    entity = dict(id="original-ai-entity", type="note")
    effective = dict(page, entities=[entity])
    db_path = runs / ".workspace.sqlite"
    with sqlite3.connect(db_path) as db:
        db.executescript(Path("src/core/workspace/schema.sql").read_text(encoding="utf-8"))
        db.execute("UPDATE metadata SET value=42 WHERE key='revision'")
        db.execute("INSERT INTO lots VALUES (?,?,?,?)", (LOT, "{}", "artifacts", "old"))
        db.execute("INSERT INTO documents VALUES (?,?,?)", (LOT, "doc", "{}"))
        db.execute(
            "INSERT INTO pages VALUES (?,?,?,?,?,?,?,?)",
            (LOT, REF, "doc", 0, 1, None, None, dump(page)),
        )
        db.execute(
            "INSERT INTO parsed_entities VALUES (?,?,?,?,?,?,?,?,?)",
            (
                LOT,
                REF,
                0,
                "original-parser-entity",
                "note",
                None,
                None,
                None,
                dump(dict(id="original-parser-entity", type="note")),
            ),
        )
        db.execute(
            "INSERT INTO parsed_gaps VALUES (?,?,?,?,?,?,?)",
            (LOT, REF, 0, "old-gap", "test", "OPEN", "{}"),
        )
        db.execute(
            "INSERT INTO sources VALUES (?,?,?,?,?,?,?)",
            ("original-ai-source", LOT, REF, "ai", "ai", "{}", 1),
        )
        db.execute(
            "INSERT INTO sources VALUES (?,?,?,?,?,?,?)",
            ("original-manual-source", LOT, REF, "history", "manual", "{}", 1),
        )
        db.execute(
            "INSERT INTO ready_projection VALUES (?,?,?,?)", (LOT, REF, "existing-ready", "{}")
        )
        db.execute(
            "INSERT INTO detail_projection VALUES (?,?,?)",
            (LOT, REF, zlib.compress(dump(dict(page=effective)).encode())),
        )
    selection = dict(
        lot=LOT,
        ref=REF,
        source_digest=identity.source_digest,
        layout_revision=identity.layout_revision,
        index=0,
    )
    _, _, _, stages = b.workspace_snapshot(runs, selection, 42)
    record = dict(index=0, status="ok", **validate(identity, p.layout, stages))
    base_dir = runs / "diagnostics"
    sample = write(base_dir / "sample.json", dict(revision=42, records=[selection]))
    baseline = write(
        base_dir / "baseline.json",
        dict(
            revision=42,
            schema=SCHEMA,
            policy=POLICY,
            mode="shadow",
            implementation="c" * 64,
            records=[record],
            selection_digest=fingerprint([selection]),
        ),
    )
    result = c.run_pages(
        [c.PageInput(identity, p.layout, record, src)],
        base_dir / "m3",
        reader_version=VERSION,
        provenance=dict(
            revision=42,
            baseline_digest=file_digest(baseline),
            sample_digest=file_digest(sample),
            m1_implementation="c" * 64,
        ),
    )
    root = base_dir / "m3" / "runs" / result["run_id"]
    generation = b.build_generation(runs, sample, baseline, root)
    artifact = b.publish_generation(runs, generation)
    return runs, db_path, src, sample, baseline, root, generation, artifact


def client(runs, monkeypatch, generation=None, enable=True, demo=False):
    monkeypatch.setenv("NURSIND_PUNCH_COVERAGE_SHADOW", "1" if enable else "0")
    if generation:
        monkeypatch.setenv("NURSIND_PUNCH_COVERAGE_GENERATION", generation)
    else:
        monkeypatch.delenv("NURSIND_PUNCH_COVERAGE_GENERATION", raising=False)
    app = FastAPI()
    app.include_router(configured_router(runs, demo=demo))
    return TestClient(app)


def query(client, rev=42, ref=REF):
    response = client.get(
        "/api/workspace/punch-coverage-shadow", params=dict(lot=LOT, ref=ref, revision=rev)
    )
    assert response.status_code == 200 and response.headers["cache-control"] == "private, no-store"
    return response.json()


def test_feature_off_and_demo_do_not_access_any_files(tmp_path, monkeypatch):
    assert query(client(tmp_path, monkeypatch, enable=False))["status"] == "DISABLED"
    assert query(client(tmp_path, monkeypatch, enable=True, demo=True))["status"] == "DISABLED"
    assert query(client(tmp_path, monkeypatch, enable=True))["status"] == "UNAVAILABLE"
    assert list(tmp_path.iterdir()) == []


def test_exact_generation_get_preserves_every_original_id_and_db_bytes(setup, monkeypatch):
    runs, db, src, sample, baseline, root, generation, artifact = setup
    before = file_digest(db), file_digest(src), file_digest(artifact)
    api = client(runs, monkeypatch, generation["id"])
    result = query(api)
    assert result["status"] == "AVAILABLE" and result["coverage_state"] in (
        "SUSPECT",
        "INDETERMINATE",
    )
    assert result["operational_state"] == {"parsed": "READY", "effective": "READY"}
    assert result["parser_identity"] == PARSER and result["recovery"]["obligations_closed"] == 0
    assert (
        result["canonical_changed"] is False
        and result["events_admitted"] == 0
        and result["gaps_closed"] == 0
    )
    assert result["recovery"]["state"] in c.TERMINAL
    assert query(api, ref=REF.replace("#p1", "#p2"))["status"] == "NOT_ANALYZED"
    assert query(api, rev=41)["status"] == "STALE"
    assert api.post("/api/workspace/punch-coverage-shadow").status_code == 405
    assert b.publish_generation(runs, generation) == artifact
    with sqlite3.connect(db) as con:
        assert con.execute("SELECT id FROM sources ORDER BY id").fetchall() == [
            ("original-ai-source",),
            ("original-manual-source",),
        ]
        assert con.execute("SELECT id FROM parsed_entities").fetchall() == [
            ("original-parser-entity",)
        ]
        assert con.execute("SELECT id FROM parsed_gaps").fetchall() == [("old-gap",)]
        assert con.execute("SELECT entity_id FROM ready_projection").fetchall() == [
            ("existing-ready",)
        ]
    assert before == (file_digest(db), file_digest(src), file_digest(artifact))


@pytest.mark.parametrize(
    "change",
    ["revision", "parser", "source", "layout", "ai", "manual", "ready", "effective", "artifact"],
)
def test_mismatch_never_serves_evidence(setup, monkeypatch, change):
    runs, db, src, sample, baseline, root, generation, artifact = setup
    if change == "source":
        src.write_bytes(b"changed")
    elif change == "artifact":
        generation["pages"] = {}
        write(artifact, generation)
        generation["id"] = artifact.stem
    else:
        with sqlite3.connect(db) as con:
            if change == "revision":
                con.execute("UPDATE metadata SET value=43 WHERE key='revision'")
            elif change in ("parser", "layout"):
                value = json.loads(con.execute("SELECT payload FROM pages").fetchone()[0])
                if change == "parser":
                    value["integration_context"]["page"]["parser_run"]["parser_fingerprint"] = (
                        "d" * 64
                    )
                else:
                    value["integration_context"]["spatial_context"]["width"] = 401
                con.execute("UPDATE pages SET payload=?", (dump(value),))
            elif change in ("ai", "manual"):
                con.execute("UPDATE sources SET active=0 WHERE origin=?", (change,))
            elif change == "ready":
                con.execute("UPDATE ready_projection SET payload='changed'")
            else:
                value = json.loads(
                    zlib.decompress(
                        con.execute("SELECT payload FROM detail_projection").fetchone()[0]
                    )
                )
                value["page"]["entities"][0]["id"] = "different"
                con.execute(
                    "UPDATE detail_projection SET payload=?", (zlib.compress(dump(value).encode()),)
                )
    result = query(client(runs, monkeypatch, generation["id"]))
    assert result["status"] == ("UNAVAILABLE" if change == "artifact" else "STALE")
    assert not {"evidence", "obligations", "coverage_state", "recovery"}.intersection(result)


def test_no_stale_seal_or_partial_coordinator(setup):
    runs, db, src, sample, baseline, root, generation, artifact = setup
    final = root / "final.json"
    value = json.loads(final.read_bytes())
    value["diagnostic_status"] = "PAUSED"
    write(final, b.sealed({k: v for k, v in value.items() if k != "id"}))
    with pytest.raises(ValueError, match="invalid_coordinator_generation"):
        b.build_generation(runs, sample, baseline, root)
    with sqlite3.connect(db) as con:
        con.execute("UPDATE metadata SET value=43 WHERE key='revision'")
    with pytest.raises(ValueError, match="workspace_revision"):
        b.build_generation(runs, sample, baseline)
