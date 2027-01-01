"""Crash recovery advances on positive evidence, never by repeating an attempted write."""
from secrets import token_hex
from time import monotonic, sleep

from core.workspace.medium_campaign import ledger, local, quarantine
from core.workspace.medium_campaign.checks import check_assets, check_plan, need, seal


def ticket(row):
    stage = row["history"][-1]
    if stage not in ("prepared", "uploaded"):
        return None
    return seal({"batch": row, "next": "upload" if stage == "prepared" else "launch"})


def prepare(paths, register, history, packet, progress):
    plan = packet["plan"]
    check_plan(plan)
    if history and history[-1]["plan"] == plan:
        return history[-1]
    need(not history or history[-1]["history"][-1] in ("cleaned", quarantine.TERMINAL), "other_batch_pending")
    info, files = local.prepare(paths, plan, packet["selection"], packet["worker"].encode(),
                                packet["entry"].encode(), progress)
    check_assets(plan, info)
    ledger.compatible(history, plan, info)
    if plan.get("separated"):
        local.check_prepare_prefix(paths, files)
    for name, value in files.items():
        local.write_once(paths.transit/name, value)
    local.inspect_transit(paths, info)
    history.append(dict(plan=plan, history=[], utc={}))
    ledger.advance(register, history, "prepared", info)
    return history[-1]


def attempt(paths, register, history, action, approval, sdk, progress):
    row = history[-1]
    start = "prepared" if action == "upload" else "uploaded"
    need(action in ("upload", "launch") and row["history"][-1] == start, "action_already_attempted")
    need(approval.get("intent") == ticket(row) and approval.get("owner_only") is True
         and approval.get("no_active_events") is True and approval.get("persistence_checked") is True,
         "separate_authorization_required")
    local.revalidate(paths, row, progress)
    progress.phase("Medium | verifica accessi e versione")
    preflight = sdk("preflight_"+action, row)
    local.live_exclusions(paths, row["plan"]["keys"])
    progress.phase("Medium | registrazione intento")
    nonce = token_hex(32)
    evidence = dict(approval=approval["intent"], owner_only=True, no_active_events=True,
                    persistence_checked=True, preflight=preflight, authorization=seal(nonce))
    ledger.advance(register, history, "upload_attempted" if action == "upload" else "run_attempted",
                   evidence)
    # From here, any interruption (even before the response) is read-only on resume.
    progress.phase("Medium | "+action)
    sdk(action, {**row, "_permission": nonce})


def resume(paths, register, history, sdk, verify, progress, *, timeout=0, pause=sleep, hold_frame=None):
    deadline = monotonic()+timeout
    row = history[-1]
    need(hold_frame is None or row["history"][-1] == "downloaded", "hold_stage")

    def authorize(claim):
        need(hold_frame == claim["approval"], "hold_consent_required")
        row["isolation"] = claim
        ledger.save(register, history)

    if "isolation" in row and hold_frame is not None:
        need(hold_frame == row["isolation"]["approval"], "hold_approval")
    previous_stage = None
    while True:
        stage = row["history"][-1]
        if stage in ("prepared", "uploaded", "cleaned", quarantine.TERMINAL):
            return None
        need(stage != quarantine.PENDING, "quarantine_confirmation_required")
        if stage != previous_stage:
            progress.phase("Medium | riconciliazione "+stage)
            previous_stage = stage
        progress.set_activity("verifica "+stage)
        waiting = None
        if stage == "upload_attempted":
            value = sdk("inspect_upload", row)
            waiting = value.get("waiting")
            target = "uploaded"
        elif stage in ("run_attempted", "running"):
            value = sdk("inspect_run", row)
            waiting = value.get("waiting")
            if stage == "run_attempted":
                target = "running"
            elif value.get("status") != "COMPLETE" or value["reserved"]:
                waiting = value.get("status", waiting)
            else:
                target = "complete"
        elif stage == "complete":
            value = sdk("download", row)
            target = "downloaded"
        elif stage == "downloaded":
            value = local.retire(paths, row, verify_only=False, authorize=authorize,
                                 explicit=hold_frame is not None)
            need(verify(row) == value, "independent_reread_failed")
            target = "retired"
        elif stage == "retired":
            need(verify(row) == row["retired"], "receipts_changed")
            value = local.compare(paths, row)
            target = "compared"
        elif stage == "compared":
            local.verify_published(paths, row)
            value = local.cleanup(paths, row)
            target = "cleaned"
        else:
            raise ValueError("unknown_stage")
        if waiting:
            remaining = deadline-monotonic()
            if remaining <= 0 or waiting in ("upload_unresolved", "launch_unresolved"):
                return waiting
            progress.set_activity("attesa "+waiting)
            pause(min(11, remaining))
            continue
        ledger.advance(register, history, target, value)
