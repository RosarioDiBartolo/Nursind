"""One durable, atomically replaced private register per campaign."""
from datetime import datetime, timezone
import json
import os
from pathlib import Path
from tempfile import NamedTemporaryFile

from core.workspace.medium_campaign.checks import check_assets, check_plan, encode, need, safe, seal
from core.workspace.medium_campaign.held import audit
from core.workspace.medium_campaign import quarantine


STEPS = ("prepared", "upload_attempted", "uploaded", "run_attempted", "running",
         "complete", "downloaded", "retired", "compared", "cleaned")


def load(path):
    path = safe(path)
    if not path.exists():
        audit(path.parent, [])
        return []
    data = json.loads(path.read_bytes())
    batches = data["batches"]
    need(data["schema"] == 1 and data["seal"] == seal(batches), "ledger_invalid")
    done = []
    for row in batches:
        check_plan(row["plan"])
        check_assets(row["plan"], row["prepared"], bundle=row.get("downloaded"))
        compatible(done, row["plan"], row["prepared"])
        if quarantine.PENDING in row or quarantine.TERMINAL in row:
            need(any(r["history"][-1] == "cleaned" for r in done), "missing_prior_release")
            quarantine.audit(row)
        else:
            need(list(row["history"]) == list(STEPS[:len(row["history"])]), "invalid_history")
            need(row["history"] and row["history"][-1] in STEPS, "invalid_stage")
        done.append(row)
    audit(path.parent, batches)
    return batches


def compatible(batches, plan, prepared):
    if not batches:
        need(not plan.get("separated"), "unexpected_separation")
        return
    last = batches[-1]
    need(last["history"][-1] in ("cleaned", quarantine.TERMINAL), "other_batch_pending")
    release = next(r for r in reversed(batches) if r["history"][-1] == "cleaned")
    prev = release["plan"]
    separated = any(r["history"][-1] == quarantine.TERMINAL for r in batches)
    need(bool(plan.get("separated")) == separated, "separation_marker")
    need(all(plan[k] == prev[k] for k in ("owner", "dataset", "kernel", "kernel_id")),
         "campaign_changed")
    need(plan["number"] == last["plan"]["number"]+1
         and all(plan[k] == prev[k]+1 for k in ("dataset_version", "kernel_version")),
         "version_gap")
    need(plan["previous_files"] == release["prepared"]["files"]
         and plan["previous_cell"] == prev["cell"]
         and plan["previous_bundle"] == release["downloaded"], "previous_release_changed")
    for row in batches:
        need(not set(plan["keys"]).intersection(row["plan"]["keys"]), "key_already_attempted")
        need(not set(prepared["rasters"]).intersection(row["prepared"]["rasters"]),
             "image_already_attempted")
        if row["history"][-1] == quarantine.TERMINAL:
            blocked = row[quarantine.PENDING]["entries"].values()
            images = {v[name] for v in blocked for name in ("model", "rgb")}
            members = {d for p in prepared["pins"].values() for d in p["files"].values()}
            need(not images.intersection(prepared["models"] + prepared["rasters"])
                 and not members.intersection(v["png"] for v in blocked), "image_quarantined")
            previous = row["prepared"]["files"]
            need(not previous.keys() & prepared["files"].keys()
                 and not {x["sha256"] for x in previous.values()}.intersection(
                     x["sha256"] for x in prepared["files"].values())
                 and all(plan[f] != row["plan"][f] for f in ("entry", "worker", "cell")), "program_quarantined")


def save(path, batches):
    path = safe(path)
    payload = encode({"schema": 1, "batches": batches, "seal": seal(batches)})
    with NamedTemporaryFile(dir=path.parent, delete=False, suffix=".part") as f:
        tmp = Path(f.name)
        try:
            f.write(payload)
            f.flush()
            os.fsync(f.fileno())
        except BaseException:
            f.close()
            tmp.unlink(missing_ok=True)
            raise
    try:
        os.replace(tmp, path)
        if os.name == "posix":
            fd = os.open(path.parent, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
    finally:
        tmp.unlink(missing_ok=True)
    need(load(path) == batches, "ledger_reread_failed")


def advance(path, batches, step, evidence):
    row = batches[-1]
    route = quarantine.STEPS if step in (quarantine.PENDING, quarantine.TERMINAL) else STEPS
    need(tuple(row["history"]) + (step,) == route[:len(row["history"])+1], "invalid_transition")
    row["history"].append(step)
    row["utc"][step] = datetime.now(timezone.utc).isoformat()
    row[step] = evidence
    if route is quarantine.STEPS:
        quarantine.audit(row)
    save(path, batches)
