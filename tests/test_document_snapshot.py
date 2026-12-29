import importlib
import json
import logging
from pathlib import Path
import sqlite3
import sys
import time
from contextlib import closing

import pytest

from core.workspace.e2 import identity, storage, sample
from core.workspace import global_parser_replay as replay
from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation


@pytest.fixture
def plan(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).parents[1] / "src/scripts"))
    cli = importlib.import_module("document_snapshot")
    folder = tmp_path / "diagnostics" / "plan"
    legacy = folder / "OP-E2"
    legacy.mkdir(parents=True)
    with closing(sqlite3.connect(legacy / "results.sqlite")) as old:
        old.execute("create table results(key,dep,payload)")
    groups = []
    aliases = {}
    hashes = {}
    with closing(sqlite3.connect(tmp_path / ".workspace.sqlite")) as db, db:
        db.executescript("""
        create table metadata(key,value);
        insert into metadata values('revision',3563);
        create table detached_sources(lot,id,generation,reason,payload);
        create table documents(lot,id,payload);
        create table lots(id,manifest);
        create table pages(lot,doc,number,ref,payload);
        create table detail_projection(lot,ref,payload);
        create table sources(lot,ref,id,origin,active);
        create table parsed_entities(lot,ref,ordinal);
        create table parsed_gaps(lot,ref,ordinal);
        create table canonical_review_history(lot,ref,status);
        create table explorer_projection(lot,ref,stage);
        create table ready_projection(lot,ref,entity_id);
        """)
        for a in "ABC":
            doc = tmp_path / f"{a}.json"
            doc.write_text(a)
            hashes[str(doc)] = a
            db.execute(
                "insert into documents values('L',?,?)",
                (str(doc), json.dumps(dict(source_digest=a))),
            )
            rows = []
            for n in (1, 2):
                ref = a + str(n)
                db.execute("insert into pages values('L',?,?,?,'period')", (str(doc), n, ref))
                db.execute(
                    "insert into detail_projection values('L',?,?)",
                    (ref, replay.packed(dict(page=dict(geometry=dict(layout_revision="frame"))))),
                )
                rows.append(
                    dict(
                        sha=a,
                        doc=str(doc),
                        page=n,
                        lot="L",
                        ref=ref,
                        medium_present=False,
                        blind=False,
                    )
                )
                aliases[a, n] = [rows[-1]]
            groups.append(rows)
        db.execute("insert into lots values('L',?)", (json.dumps(dict(document_hashes=hashes)),))
    monkeypatch.setattr(cli.work, "inventory", lambda *_: (groups, aliases))
    monkeypatch.setattr(cli.work.medium, "archive_index", lambda *_: (tmp_path, {}, {}))
    monkeypatch.setattr(cli, "cohort", lambda *_: ({}, set()))
    monkeypatch.setattr(cli.work, "regional", lambda *_: {})
    monkeypatch.setattr(
        cli.work,
        "document",
        lambda db, rows, *a, **kw: [
            dict(validation={}, diagnostic=False, proposals=[], traces={}) for r in rows
        ],
    )
    monkeypatch.setattr(cli.identity, "rules", lambda: ("producer", True))
    monkeypatch.setattr(cli, "setup_logging", lambda *a, **kw: None)
    return cli, folder, groups


def execute(plan, check=None, revision=None):
    cli, folder, groups = plan
    with progress_operation("test", interval=0.02) as op:
        return cli.execute(folder, None if check else 2, op, check, revision)


@pytest.mark.parametrize(
    "change",
    [
        """insert into detached_sources values('L','id','g','reason','{"ref":"@2"}')""",
        "insert into sources values('L','@1','id','manual',0)",
        "update detail_projection set payload=x'02' where ref='@1'",
        "update pages set payload='other' where ref='@2'",
        "insert into documents values('L','alias','{\"source_digest\":\"@\"}')",
        "insert into canonical_review_history values('L','@2','REVIEWED')",
    ],
)
def test_selective_resume(plan, change):
    cli, folder, groups = plan
    a, b, _ = sample.order(groups, set())[0]
    assert execute(plan)["counts"] == {"computed": 2}
    assert execute(plan, sample.key(a), 3563)["status"] == "CURRENT_HOLD"
    with closing(sqlite3.connect(folder.parents[1] / ".workspace.sqlite")) as db, db:
        db.execute(change.replace("@", a[0]["sha"]))
        db.execute("update metadata set value=3564")
    with pytest.raises(ValueError, match="stale_revision"):
        execute(plan, sample.key(b), 3563)
    with pytest.raises(ValueError, match="group_changed"):
        execute(plan, sample.key(a), 3564)
    assert execute(plan, sample.key(b), 3564)["status"] == "CURRENT_HOLD"
    resumed = execute(plan)
    assert resumed["sample"]["documents"] == 2
    assert resumed["counts"] == {"reused": 2}  # frozen generation
    with closing(replay.ro(folder / "OP-E2-W/results.sqlite")) as cache:
        assert cache.execute("select count(*) from results").fetchone()[0] == 2
    Path(b[0]["doc"]).write_text("changed")
    with pytest.raises(ValueError, match="source_changed"):
        execute(plan, sample.key(b), 3564)
    assert execute(plan)["counts"] == {"computed": 1, "reused": 1}


def test_legacy_and_tamper(plan):
    cli, folder, groups = plan
    rows = groups[0]
    key = sample.key(rows)
    with (
        closing(sqlite3.connect(":memory:")) as cache,
        closing(replay.ro(folder.parents[1] / ".workspace.sqlite")) as db,
    ):
        storage.init(cache)
        pages = [
            dict(
                page=n,
                validation={},
                diagnostic=False,
                proposals=[],
                traces=dict(published=dict(frame="frame", regions=[])),
                preimage=fingerprint(dict(geometry=dict(layout_revision="frame"))),
            )
            for n in (1, 2)
        ]
        item = dict(
            key=key,
            dep="old",
            status="HOLD",
            rules=identity.LEGACY,
            revision=3563,
            pages=pages,
            summary=cli.work.summarize(pages),
        )
        storage.save(cache, item)
        assert identity.migrate(cache, key, "old", True, db, rows) == pages
        assert identity.migrate(cache, key, "wrong", True, db, rows) is None
        assert identity.migrate(cache, key, "old", False, db, rows) is None
        pages[0]["preimage"] = "stale"
        storage.save(cache, item)
        with pytest.raises(ValueError, match="legacy_preimage"):
            identity.migrate(cache, key, "old", True, db, rows)
        cache.execute("update results set seal=''")
        with pytest.raises(ValueError, match="checkpoint_corrupt"):
            storage.read(cache, key)


@pytest.mark.parametrize("flags", [[], ["--verbose"], ["--json"]])
def test_partial_modes(plan, flags, monkeypatch, capsys, caplog):
    cli, folder, groups = plan

    def fail(*a, **kw):
        exc = ValueError("frozen_layout_unbound")
        exc.unbound = [2]
        raise exc

    monkeypatch.setattr(cli.work, "document", fail)
    monkeypatch.setattr(sys, "argv", ["document_snapshot", str(folder), "--limit", "1", *flags])
    with caplog.at_level(logging.INFO):
        assert cli.main() == 1
    stdout = capsys.readouterr().out
    assert "PARTIAL" in stdout and ("unbound" in stdout) == ("--json" in flags)
    assert "stato=partial" in caplog.text
    with closing(replay.ro(folder / "OP-E2-W/results.sqlite")) as cache:
        rec = replay.unpack(cache.execute("select payload from results").fetchone()[0])
        assert [p["status"] for p in rec["pages"]] == ["HOLD_DOCUMENT", "HOLD_FRAME"]


def test_lock_and_wait(plan, caplog, monkeypatch):
    cli, folder, _ = plan
    with cli.run_lease(folder / "OP-E2/job.lock"), pytest.raises(RuntimeError):
        execute(plan)
    assert not (folder / "OP-E2-W").exists()
    original = cli.work.document

    def slow(*args, **kw):
        time.sleep(0.07)
        return original(*args, **kw)

    monkeypatch.setattr(cli.work, "document", slow)
    with caplog.at_level(logging.INFO):
        execute(plan)
    assert (
        "heartbeat" in caplog.text
        and "nessun elemento" in caplog.text
        and "stato=success" in caplog.text
    )


def test_sample():
    groups = [
        [dict(lot="B1/x", sha=str(i), doc=str(i), medium_present=i % 2 == 0)] * (i % 9 + 1)
        for i in range(160)
    ]
    ordered, chosen, sizes = sample.order(groups, {sample.key(groups[0])})
    assert len(chosen) >= 100 and len(sizes) == 6 and len(set(map(sample.key, ordered))) == 160
    assert ordered[0] == groups[0]


def test_weighted_rate():
    sizes = {"B1|small": 900, "B1|large": 100}
    samples = [("B1|small", 1, dict(total=1))] * 50 + [("B1|large", 10, dict(total=2))] * 50
    assert sample.report(samples[:-1], sizes)["weighted_pages_per_second"] is None
    assert sample.report(samples, sizes)["weighted_pages_per_second"] == pytest.approx(1900 / 1100)


def test_wrong_revision_and_changed_snapshot(plan):
    cli, folder, _ = plan
    with closing(sqlite3.connect(folder.parents[1] / ".workspace.sqlite")) as db, db:
        db.execute("update metadata set value=3564")
    with pytest.raises(ValueError, match="wrong_source_revision"):
        execute(plan)
    assert not (folder / "OP-E2-W/snapshot.json").exists()


def test_preserve_legacy_on_switch(plan, monkeypatch):
    cli, folder, groups = plan
    rows = groups[0]
    key = sample.key(rows)
    with closing(replay.ro(folder.parents[1] / ".workspace.sqlite")) as db:
        manifest = json.loads(db.execute("select manifest from lots").fetchone()[0])
    _, dep = identity.inputs(
        rows, (folder, {}, {}), {}, {}, True, manifest, fingerprint({}), "producer"
    )
    pages = [
        dict(
            page=n,
            validation={},
            diagnostic=False,
            proposals=[],
            traces=dict(published=dict(frame="frame", regions=[])),
            preimage=fingerprint(dict(geometry=dict(layout_revision="frame"))),
        )
        for n in (1, 2)
    ]
    item = dict(
        key=key,
        dep=dep,
        status="HOLD",
        rules=identity.LEGACY,
        revision=3563,
        pages=pages,
        summary=cli.work.summarize(pages),
    )
    with closing(sqlite3.connect(folder / "OP-E2/results.sqlite")) as old, old:
        old.execute("insert into results values(?,?,?)", (key, dep, replay.packed(item)))
    monkeypatch.setattr(cli.work, "document", lambda *a, **kw: pytest.fail("unexpected parse"))
    with progress_operation("switch") as op:
        result = cli.execute(folder, 1, op)
    assert result["counts"] == {"migrated": 1}
    assert result["status"] == "CHECKPOINT"
    assert execute(plan, key, 3563)["status"] == "CURRENT_HOLD"
