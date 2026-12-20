from concurrent.futures import ThreadPoolExecutor
from graphlib import CycleError
import json

import pytest

from core.drive.fs_utils import atomic_output
from core.drive.io_json import write_json
from core.pipeline.task_graph import Task, TaskGraph
from core.pipeline.task_store import TaskStore, run_lease


def publish(path, value):
    write_json(str(path), value)
    return {"artifact": str(path), "value": value}


def run_graph(graph):
    while len(graph.states) < len(graph.tasks) or graph.futures:
        changed = graph.submit_ready()
        if graph.futures:
            graph.collect(next(iter(graph.futures)))
        elif not changed:
            break


def test_dependency_outputs_invalidate_descendants_and_missing_artifacts_are_rebuilt(tmp_path):
    store = TaskStore(tmp_path / "tasks.sqlite")
    with ThreadPoolExecutor(2) as pool:
        def build(value):
            graph = TaskGraph(store, {"cpu": pool}, {"cpu": 2})
            graph.add([
                Task("source", "source", publish, (tmp_path / "a.json", value), identity=value),
                Task("child", "child", publish, (tmp_path / "b.json", "derived"),
                     dependencies=("source",)),
            ])
            run_graph(graph)
            return graph

        assert build("one").metrics["tasks_executed"] == 2
        assert build("one").metrics["tasks_reused"] == 2
        assert build("two").metrics["tasks_executed"] == 2
        (tmp_path / "a.json").write_text("corrupt", encoding="utf-8")
        repaired = build("two")
        assert repaired.metrics["tasks_executed"] == 1
        assert json.loads((tmp_path / "a.json").read_text()) == "two"
    store.close()


def test_graph_rejects_cycles_and_blocks_only_failed_dependents(tmp_path):
    store = TaskStore(tmp_path / "tasks.sqlite")
    with ThreadPoolExecutor(2) as pool:
        graph = TaskGraph(store, {"cpu": pool}, {"cpu": 2})
        with pytest.raises(CycleError):
            graph.add([Task("a", "a", publish, dependencies=("b",)),
                       Task("b", "b", publish, dependencies=("a",))])

        def fail():
            raise OSError("broken source")

        graph.add([Task("bad", "bad", fail),
                   Task("blocked", "child", publish, dependencies=("bad",)),
                   Task("good", "good", publish, (tmp_path / "good.json", "ok"))])
        run_graph(graph)
        assert graph.states == {"bad": "failed", "good": "completed", "blocked": "blocked"}
    store.close()


def test_atomic_write_preserves_previous_result_on_failure(tmp_path):
    path = tmp_path / "result.json"
    path.write_text("previous", encoding="utf-8")
    with pytest.raises(OSError):
        with atomic_output(path, encoding="utf-8") as handle:
            handle.write("incomplete")
            raise OSError("disk error")
    assert path.read_text() == "previous"
    assert list(tmp_path.glob(".write-*")) == []


def test_output_lease_prevents_competing_coordinators_and_releases_after_error(tmp_path):
    path = tmp_path / "coordinator.lock"
    with run_lease(path):
        with pytest.raises(RuntimeError, match="Another extraction"):
            with run_lease(path):
                pytest.fail("A second coordinator entered")
    with run_lease(path):
        pass


def test_restart_reclassifies_running_tasks_and_retries_them(tmp_path):
    path = tmp_path / "tasks.sqlite"
    store = TaskStore(path)
    task = Task("interrupted", "write", publish, (tmp_path / "recovered.json", "complete"))
    store.start(task, "inputs")
    store.close()
    store = TaskStore(path)
    assert store.db.execute("SELECT state FROM tasks").fetchone()[0] == "running"
    with run_lease(tmp_path / "coordinator.lock"):
        assert store.recover_interrupted() == 1
        assert store.db.execute("SELECT state FROM tasks").fetchone()[0] == "interrupted"
    with ThreadPoolExecutor(1) as pool:
        graph = TaskGraph(store, {"cpu": pool}, {"cpu": 1})
        graph.add([task])
        run_graph(graph)
        assert graph.states[task.key] == "completed"
    store.close()


def test_extraction_lease_covers_planning_even_when_there_are_no_tasks(tmp_path):
    from core.documents.options import ExtractDocumentsFromIndexOptions
    from core.documents.runtime import run_extraction

    options = ExtractDocumentsFromIndexOptions(
        out=str(tmp_path), index="not-read-while-locked", included="", excluded="",
    )
    with run_lease(tmp_path / ".tasks/coordinator.lock"):
        with pytest.raises(RuntimeError, match="Another extraction"):
            run_extraction(options, auto_load_creds=False)
