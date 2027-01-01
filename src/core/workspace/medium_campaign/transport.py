"""Version checks shared by the read-only reconciliation and explicit mutation paths."""
from core.workspace.medium_campaign.checks import check_assets, checked, need
from core.workspace.medium_campaign.qualification import live_exclusions
from core.workspace.medium_campaign.local import inspect_transit, write_once
from core.workspace.medium_campaign import quarantine


def expected(state, plan, *, uploaded, launched):
    need(state["dataset"] == plan["dataset_version"] - int(not uploaded)
         and state["kernel"] == plan["kernel_version"] - int(not launched)
         and state["cell"] == plan["cell" if launched else "previous_cell"], "unexpected_remote_version")


def execute(client, action, row, paths):
    plan, prepared = row["plan"], row["prepared"]
    check_assets(plan, prepared)
    state = client.state()
    d, k = plan["dataset_version"], plan["kernel_version"]
    guarded = bool(plan.get("separated"))
    if action == "inspect_quarantine":
        need(tuple(row["history"]) in (quarantine.STEPS[:2], quarantine.STEPS[:3]), "not_failed_upload")
        expected(state, plan, uploaded=False, launched=False)
        need(state["ready"] and state["status"] == "COMPLETE" and state["reserved"] == 0,
             "quarantine_not_idle")
        client.verify_files(d-1, plan["previous_files"])
        client.output(k-1, plan["previous_bundle"])
        client.no_successor(d-1)
        final = client.state()
        expected(final, plan, uploaded=False, launched=False)
        need(final["ready"] and final["status"] == "COMPLETE" and final["reserved"] == 0,
             "quarantine_not_idle")
        return quarantine.release(row)
    if action in ("upload", "launch", "preflight_upload", "preflight_launch"):
        uploading = action.endswith("upload")
        expected(state, plan, uploaded=not uploading, launched=False)
        need(state["ready"] and state["status"] == "COMPLETE" and state["reserved"] == 0
             and state["available"] > 900, "not_idle_or_quota")
        inspect_transit(paths, prepared)
        if not action.startswith("preflight_"):
            live_exclusions(paths, plan["keys"])
            if guarded:
                # Reacquire the exact release after the intent, before any mutation.
                client.verify_files(d-1 if uploading else d, plan["previous_files"] if uploading else prepared["files"])
                client.no_successor(d-1 if uploading else d)
                latest = client.state()
                expected(latest, plan, uploaded=not uploading, launched=False)
                need(latest["ready"] and latest["status"] == "COMPLETE" and latest["reserved"] == 0
                     and latest["available"] > 900, "environment_changed")
                live_exclusions(paths, plan["keys"])
            if uploading:
                client.upload(paths.transit, prepared["files"])
            else:
                entry = checked(paths.transit/"entry.ipynb", prepared["private"]["entry.ipynb"])
                client.launch(entry)
            return {"requested": True}
        if uploading:
            client.verify_files(d-1, plan["previous_files"])
            client.output(k-1, plan["previous_bundle"])
        else:
            client.verify_files(d, prepared["files"])
        if guarded:
            client.no_successor(d-1 if uploading else d)
        # The second GET closes the long download window. Never continue across a version change.
        final = client.state()
        expected(final, plan, uploaded=not uploading, launched=False)
        need(final["ready"] and final["status"] == "COMPLETE" and final["reserved"] == 0
             and final["available"] > 900, "environment_changed")
        return final
    if action == "inspect_upload":
        if state["dataset"] == d-1:
            expected(state, plan, uploaded=False, launched=False)
            return {"waiting": "upload_unresolved"}
        expected(state, plan, uploaded=True, launched=False)
        if not state["ready"]:
            return {"waiting": "dataset_pending"}
        client.verify_files(d-1, plan["previous_files"])
        client.verify_files(d, prepared["files"])
        if guarded:
            client.no_successor(d)
        expected(client.state(), plan, uploaded=True, launched=False)
        return {"dataset": d, "verified": len(prepared["files"])}
    if action == "inspect_run" and state["kernel"] == k-1:
        expected(state, plan, uploaded=True, launched=False)
        return {"waiting": "launch_unresolved"}
    expected(state, plan, uploaded=True, launched=True)
    need(state["ready"], "input_unavailable")
    if guarded:
        client.no_successor(d)
    if action == "inspect_run":
        need(state["status"] in ("RUNNING", "QUEUED", "COMPLETE"), "kernel_failed")
        return {"kernel": k, "status": state["status"], "reserved": state["reserved"]}
    need(action == "download" and state["status"] == "COMPLETE" and state["reserved"] == 0,
         "kernel_not_stopped")
    client.verify_files(d, prepared["files"])
    info, raw = client.output(k, files=prepared["files"])
    expected(client.state(), plan, uploaded=True, launched=True)
    check_assets(plan, prepared, bundle=info)
    write_once(paths.transit/info["name"], raw)
    return info
