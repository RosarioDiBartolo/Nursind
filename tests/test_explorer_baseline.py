"""Pre-manifest selector baseline, with synthetic filesystem and publications only."""
import json

import pytest

from core.integration.review import discover_lots, select_lots
from core.pipeline.supervisor import select_lots as supervisor_lots
from core.semantic.merge import merge_integrations
from core.semantic.parsing import publish_parsed
from core.semantic.publication import generation
from core.tools.consegna.plan import discover
from test_inspector_refresh import server
from test_semantic_pipeline import publish


def write_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value), encoding="utf-8")


@pytest.fixture
def block(tmp_path):
    root = tmp_path / "Block"
    folders = ("GroupA/Same", "GroupB/Same", "Disabled")
    for folder in (*folders, "GroupA"):
        write_json(root / folder / "pipeline.json", {
            "pipeline": {"base_output_dir": "artifacts"},
            "drive": {"root_id": "synthetic-" + folder.replace("/", "-")},
        })
    # Candidate block/lot descriptors: deliberately not consumed by legacy readers.
    entries = []
    for i, folder in enumerate(folders):
        ident = f"synthetic-lot-{i}"
        write_json(root / folder / "manifest.json", {
            "schema_version": 1, "kind": "lot", "id": ident,
            "name": folder.split("/")[-1], "revision": "r1",
            "block_id": "synthetic-block",
        })
        entries.append({"id": ident, "manifest": folder + "/manifest.json",
                        "revision": "r1", "enabled": folder != "Disabled"})
    write_json(root / "manifest.json", {
        "schema_version": 1, "kind": "block", "id": "synthetic-block",
        "name": "Block", "revision": "r1", "lots": entries,
    })
    write_json(root / "indice.json", {"runs": [
        {"folder": folder, "config": folder + "/pipeline.json",
         "artifacts": folder + "/artifacts"} for folder in folders[:2]
    ]})
    (root / "Free").mkdir()
    (root / "Broken").mkdir()
    (root / "Broken/manifest.json").write_text("{", encoding="utf-8")
    (root / "Legacy/artifacts/documents/docs").mkdir(parents=True)

    first = root / folders[0] / "artifacts"
    second = root / folders[1] / "artifacts"
    publish(first, resolved=False)
    initial = publish_parsed(first)
    merge_integrations(first)
    publish(first, resolved=True)
    latest = publish_parsed(first)
    merge_integrations(first)
    publish(second, resolved=False)
    publish_parsed(second)
    merge_integrations(second)
    return root, first, initial, latest


def test_observed_selectors_disagree(block):
    root, _, _, _ = block
    assert set(discover_lots(root)) == {"GroupA", "GroupB/Same", "Disabled", "Legacy"}
    assert set(select_lots(root, ["GroupA/Same", "GroupB/Same"])) == {
        "GroupA/Same", "GroupB/Same"
    }
    assert [r["folder"] for r in supervisor_lots(root)] == ["GroupA/Same", "GroupB/Same"]
    groups = discover(root)
    assert {g.name: g.roots for g in groups} == {
        "GroupA": [root / "GroupA/Same/artifacts"],
        "GroupB": [root / "GroupB/Same/artifacts"],
    }
    assert set(server.Catalog(root).list_lots()) == {
        "GroupA/Same/artifacts", "GroupB/Same/artifacts", "Legacy/artifacts"
    }


def test_published_generation_is_not_sum_of_history(block):
    root, first, initial, latest = block
    assert initial["generation"] != latest["generation"]
    assert generation(first, "parsed", initial).is_dir()
    assert generation(first, "parsed") == generation(first, "parsed", latest)
    pointer = first / "parsed/run_manifest.json"
    before = pointer.read_bytes()
    server.Catalog(root).list_lots()
    assert pointer.read_bytes() == before
