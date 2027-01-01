"""Terminal isolation of a failed upload. No retry, upload, run or receipt."""
from datetime import datetime, timezone
import json
from time import monotonic, sleep

from .checks import checked, digest, need, pin, seal

WAIT_SECONDS = 15
PENDING = "quarantining"
TERMINAL = "quarantined"
STEPS = ("prepared", "upload_attempted", PENDING, TERMINAL)
FLAGS = ("http_error", "replay_checked", "owner_only", "no_active_events", "persistence_checked")
REASON = "upload_http_error_before_launch_puts_unknown"


def _attempt(row):
    history = row["history"]
    need(tuple(history) in (STEPS[:2], STEPS[:3], STEPS), "not_failed_upload")
    need(set(row) == {"plan", "history", "utc", *history} and set(row["utc"]) == set(history),
         "quarantine_history")
    first = {**row, "history": list(STEPS[:1]), "utc": {"prepared": row["utc"]["prepared"]}}
    for k in STEPS[1:]:
        first.pop(k, None)
    evidence = row["upload_attempted"]
    plan, state = row["plan"], evidence["preflight"]
    need(state["dataset"] == plan["dataset_version"] - 1 and state["kernel"] == plan["kernel_version"] - 1
         and state["cell"] == plan["previous_cell"] and state["ready"] is True
         and state["status"] == "COMPLETE" and state["reserved"] == 0 and state["available"] > 900,
         "quarantine_preflight")
    need(evidence["approval"] == seal({"batch": first, "next": "upload"})
         and all(evidence[f] is True for f in FLAGS[2:]) and pin(evidence["authorization"]),
         "quarantine_intent")
    return {**first, "history": list(STEPS[:2]), "upload_attempted": evidence,
            "utc": {k: row["utc"][k] for k in STEPS[:2]}}


def _pin(row, entries):
    return seal({"attempt": _attempt(row), "blocked": entries, "reason": REASON, "confirm": FLAGS})


def _entries(row, mapping):
    plan, prepared = row["plan"], row["prepared"]
    need(set(mapping) == set(plan["keys"]) and seal(mapping) == prepared["private"]["mapping.local.json"]["sha256"],
         "quarantine_mapping")
    entries = {}
    for key, item in mapping.items():
        src = item["row"]
        need(key == f"{src['sha256']}-{src['physical_page']}", "quarantine_source")
        entries[key] = dict(rgb=pin(item["frame"]["original_rgb_sha256"]), model=pin(item["model"]),
                            png=pin(item["sha256"]))
    _identities(row, entries)
    return entries


def _identities(row, entries):
    prepared = row["prepared"]
    need(set(entries) == set(row["plan"]["keys"]), "quarantine_keys")
    for k in ("rgb", "model", "png"):
        values = sorted({pin(x[k]) for x in entries.values()})
        need(len(values) == len(entries), "quarantine_duplicates")
        if k == "rgb":
            need(values == prepared["rasters"], "quarantine_rasters")
        if k == "model" and "models" in prepared:
            need(values == prepared["models"], "quarantine_models")
        if k == "png":
            need(values == sorted(d for p in prepared["pins"].values() for d in p["files"].values()),
                 "quarantine_members")


def approval(row, mapping):
    """Compute only after independent verification and exact local replay of all five inputs."""
    return _pin(row, _entries(row, mapping))


def audit(row):
    _attempt(row)
    claim = row[PENDING]
    entries = claim["entries"]
    _identities(row, entries)
    need(claim["approval"] == _pin(row, entries) and claim["reason"] == REASON
         and claim["verified"] == {f: True for f in FLAGS}, "quarantine_approval")
    a, b = [datetime.fromisoformat(x) for x in claim["observed"]]
    need((b-a).total_seconds() >= WAIT_SECONDS and claim["release"] == release(row),
         "quarantine_release")
    if row["history"][-1] == TERMINAL:
        need(row[TERMINAL] == {"remaining": 0, "claim": seal(claim)}, "quarantine_cleanup")


def release(row):
    plan = row["plan"]
    return dict(dataset=plan["dataset_version"]-1, kernel=plan["kernel_version"]-1,
                cell=plan["previous_cell"], files=seal(plan["previous_files"]),
                bundle=seal(plan["previous_bundle"]), no_successor=True)


def isolate(paths, register, history, consent, sdk, progress):
    from . import ledger, local

    row = history[-1]
    _attempt(row)
    need(len(history) >= 2 and any(r["history"][-1] == "cleaned" for r in history[:-1]),
         "missing_prior_release")
    need(all(consent.get(f) is True for f in FLAGS), "quarantine_confirmation_required")
    first = row["history"][-1] == "upload_attempted"
    if first:
        progress.phase("Medium | quarantena, riscontro dei cinque transiti")
        local.revalidate(paths, row, progress)
        name = "mapping.local.json"
        data = checked(paths.transit/name, row["prepared"]["private"][name])
        entries = _entries(row, json.loads(data))
    else:
        audit(row)
        entries = row[PENDING]["entries"]
    approval_pin = _pin(row, entries)
    need(consent.get("intent") == approval_pin, "quarantine_pin")
    if row["history"][-1] == TERMINAL:
        return
    expected = release(row)
    progress.phase("Medium | quarantena, doppio controllo della versione", total=2)
    observed = []
    for i in range(2):
        if i:
            progress.set_activity("attesa seconda lettura indipendente")
            start = monotonic()
            sleep(WAIT_SECONDS)
            need(monotonic()-start >= WAIT_SECONDS, "quarantine_wait")
        progress.set_activity("verifica SDK della versione precedente e assenza della successiva")
        need(sdk("inspect_quarantine", row) == expected, "quarantine_changed")
        observed.append(datetime.now(timezone.utc).isoformat())
        progress.advance()
    need(ledger.load(register)[-1] == row, "quarantine_changed")
    begin, end = map(datetime.fromisoformat, observed)
    need((end-begin).total_seconds() >= WAIT_SECONDS, "quarantine_clock")
    if first:
        local.inspect_transit(paths, row["prepared"])
        claim = dict(approval=approval_pin, reason=REASON, entries=entries, observed=observed,
                     verified={f: True for f in FLAGS}, release=expected)
        ledger.advance(register, history, PENDING, claim)
    need(ledger.load(register)[-1] == row, "quarantine_reread")
    progress.phase("Medium | quarantena, pulizia dei soli transiti verificati")
    local.remove_assets(paths, {**row["prepared"]["files"], **row["prepared"]["private"]})
    ledger.advance(register, history, TERMINAL, dict(remaining=0, claim=seal(row[PENDING])))
