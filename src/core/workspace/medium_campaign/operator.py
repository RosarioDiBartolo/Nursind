"""Build the in-memory handoff using an operator-supplied, separately pinned GPU program."""
from pathlib import Path
import json
import re

from core.pipeline.fingerprints import file_digest
from core.pipeline.progress import progress_operation
from core.workspace.medium_campaign.checks import check_assets, check_plan, digest, encode, keys, need, safe, seal, worker_name
from core.workspace.medium_campaign.local import Paths, inspect_entry, manifest, render_inputs
from core.workspace.medium_campaign.held import valid_keys
from core.workspace.medium_campaign import quarantine


def latest_release(history):
    return next((row for row in reversed(history) if row["history"][-1] == "cleaned"), None)


def next_batch(history, approved, checksum, first, limit=32):
    """Keep terminal quarantine disjoint from receipts and consume its keys once."""
    need(approved and len(set(approved)) == len(approved)
         and all(re.fullmatch(r"[a-f0-9]{64}-[1-9]\d*", k) for k in approved)
         and digest("\n".join(approved).encode()) == checksum, "unapproved_queue")
    need(type(limit) is int and 2 <= limit <= 32, "invalid_batch_limit")
    pending = list(approved)
    settings = dict(first)
    for row in history:
        status = row["history"][-1]
        need(status in ("cleaned", quarantine.TERMINAL) and row[status]["remaining"] == 0,
             "other_batch_pending")
        plan = row["plan"]
        need(all(plan[k] == value for k, value in settings.items())
             and plan.get("separated") == settings.get("separated"), "queue_history")
        count = len(plan["keys"])
        need(sorted(pending[:count]) == plan["keys"], "queue_overlap")
        pending = pending[count:]
        settings["number"] += 1
        if status == quarantine.TERMINAL:
            quarantine.audit(row)
            settings["separated"] = True
            continue
        read = len(valid_keys(row))
        need(row["retired"]["total"] == read
             and row["compared"]["total"] == read and row["compared"]["status"] == "ok",
             "queue_overlap")
        for field in ("kernel_version", "dataset_version"):
            settings[field] += 1
        settings.update(previous_cell=plan["cell"], previous_files=row["prepared"]["files"],
                        previous_bundle=row["downloaded"])
    size = min(limit, len(pending))
    if len(pending) == size+1:
        size -= 1
    need(size != 1, "singleton_requires_regrouping")
    return settings, sorted(pending[:size])


def preview(*, settings, selection, make_code, root=None):
    """No mutation. Return a private prepare packet and a safe digest summary, never log the packet."""
    paths = Paths(safe(root or Path.cwd()))
    need(set(selection) == {"revision", "keys", "holds_checked", "prior_runs_checked",
                            "pending", "reserved", "reusable", "held_rgb", "held_models"},
         "selection_schema")
    plan = dict(settings)
    plan.update(keys=selection["keys"], revision=selection["revision"], selection=seal(selection),
                scope=digest("\n".join(selection["keys"]).encode()),
                archive=file_digest(paths.archive),
                reviews=file_digest(paths.archive.parents[1]/"REVISIONI.csv"),
                manifest=file_digest(paths.medium/"manifest.jsonl.gz"),
                exclusions=file_digest(paths.medium/"kaggle-plan-b"/"review-exclusion-20261228.json"),
                runtime_code=seal({name: file_digest(paths.medium/f"{name}.py")
                                   for name in ("render", "storage", "receipt")}))
    keys(plan)
    with progress_operation("Medium | prova preflight RAM", interval=11) as progress:
        inputs, pins, mapping = render_inputs(paths, plan, selection, progress)
        progress.phase("Medium | associazione programma verificato")
        worker, entry = make_code(pins)
        cell = json.loads(entry)["cells"][1]["source"]
        plan.update(worker=digest(worker), entry=digest(entry), cell=digest(cell.encode()))
        check_plan(plan)
        inspect_entry(plan, worker, entry, pins)
        packet = dict(plan=plan, selection=selection, entry=entry.decode(), worker=worker.decode())
        summary = dict(pages=len(mapping), scope=plan["scope"], pins=seal(pins), mapping=seal(mapping),
                       files=manifest({**inputs, worker_name(plan): worker}),
                       entry=plan["entry"], cell=plan["cell"], program=plan["worker"], plan=seal(plan))
        summary["bytes"] = check_assets(plan, dict(files=summary["files"], pins=pins,
            rasters=sorted(v["frame"]["original_rgb_sha256"] for v in mapping.values()),
            models=sorted(v["model"] for v in mapping.values()),
            private=manifest({"entry.ipynb": entry, "mapping.local.json": encode(mapping)})))
        progress.finish(details=f"pagine={len(mapping)} ingressi=3 scritture=0")
        return packet, summary
