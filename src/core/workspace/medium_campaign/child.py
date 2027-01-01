"""Dedicated SDK process and independent local receipt reread. No CLI credentials."""
import contextlib
import json
import logging
import os
from pathlib import Path
import subprocess
import sys

from core.workspace.medium_campaign.checks import Hold, encode, need, seal

_TIMEOUT = 300
_MARGIN = 60
_REMOTE = {"preflight_upload", "preflight_launch", "upload", "launch", "inspect_upload", "inspect_run",
           "inspect_quarantine", "download"}


def call(python, action, row, root, *, renew_session=False):
    env = {**os.environ, "PYTHONPATH": str(root/"src"), "PYTHONDONTWRITEBYTECODE": "1"}
    proc = subprocess.run([python, "-B", "-m", "core.workspace.medium_campaign.child"],
                          input=encode({"action": action, "row": row, "renew_session": renew_session}),
                          cwd=root, env=env, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                          timeout=_TIMEOUT, check=False)
    need(proc.returncode == 0, "child_interrupted")
    report = json.loads(proc.stdout)
    if "error" in report:
        raise Hold(report["error"])
    return report["value"]


def _dispatch(action, row, *, renew_session=False):
    from core.workspace.medium_campaign.local import Paths, retire
    paths = Paths(Path.cwd())
    from core.workspace.medium_campaign.ledger import load
    nonce = row.pop("_permission", None)
    # The helper is deliberately unusable for an unjournalled or stale request.
    need(load(paths.campaign/"campagna.json")[-1] == row, "stale_request")
    if action == "verify":
        return retire(paths, row, verify_only=True)
    need(action in _REMOTE and type(renew_session) is bool, "sdk_action")
    from core.workspace.medium_campaign.kaggle import Kaggle, _stage, private_client
    from core.workspace.medium_campaign.transport import execute
    if action in ("upload", "launch"):
        expected = "upload_attempted" if action == "upload" else "run_attempted"
        need(row["history"][-1] == expected and nonce and row[expected]["authorization"] == seal(nonce),
             "missing_intent")
    # A preflight authorizes one subsequent SDK process. Budget for both before the intent.
    minimum = _TIMEOUT * (2 if action.startswith("preflight_") else 1) + _MARGIN
    with _stage(action), private_client(owner=row["plan"]["owner"], minimum=minimum,
                                        renew_session=renew_session) as client:
        return execute(Kaggle(client, row["plan"]), action, row, paths)


def main():
    logging.disable(logging.CRITICAL)
    try:
        request = json.load(sys.stdin.buffer)
        with contextlib.redirect_stdout(sys.stderr):
            result = {"value": _dispatch(request["action"], request["row"],
                                         renew_session=request.get("renew_session", False))}
    except Hold as exc:
        result = {"error": str(exc)}
    except Exception as exc:
        result = {"error": type(exc).__name__}
    sys.stdout.buffer.write(encode(result))


if __name__ == "__main__":
    main()
