"""One intentionally narrow, recoverable command per authorized campaign step."""
import argparse
import json
import logging
from pathlib import Path
import sys
from time import monotonic

from core.drive.logging_utils import setup_logging
from core.pipeline.progress import progress_operation
from core.pipeline.task_store import run_lease
from core.workspace.medium_campaign import child, ledger, quarantine, stages
from core.workspace.medium_campaign.checks import Hold, need, safe
from core.workspace.medium_campaign.local import Paths

logger = logging.getLogger(__name__)


def run(args, *, root, packet=None, sdk=None, verifier=None):
    paths = Paths(safe(root))
    file = paths.campaign/"campagna.json"
    hold_frame = getattr(args, "hold_frame", None)
    renew_session = getattr(args, "renew_session", False)
    need(hold_frame is None or args.action == "resume", "hold_action")
    need(not renew_session or args.action in ("upload", "launch", "resume", "quarantine"), "renew_session_action")
    need(args.action == "quarantine" or not any(getattr(args, f, False) for f in ("http_error", "replay_checked")),
         "quarantine_action")
    if args.action == "status" and not file.exists():
        ledger.load(file)
        return dict(status="empty", pages=0, stage="none")
    with progress_operation("Medium | "+args.action, interval=11) as progress, \
            run_lease(safe(paths.campaign/"campagna.lock")):
        history = ledger.load(file)
        if args.action == "prepare":
            if packet is None:
                packet = json.load(sys.stdin.buffer)
            stages.prepare(paths, file, history, packet, progress)
        need(history, "no_prepared_batch")
        row = history[-1]
        if sdk is None:
            def sdk(action, current):
                progress.set_activity("controllo accesso e fase SDK " + action)
                return child.call(args.sdk_python, action, current, paths.root, renew_session=renew_session)
        if verifier is None:
            def verifier(current):
                return child.call(sys.executable, "verify", current, paths.root)
        if args.action in ("upload", "launch"):
            approval = dict(intent=args.intent, owner_only=args.owner_only,
                            no_active_events=args.no_active_events, persistence_checked=args.persistence_checked)
            stages.attempt(paths, file, history, args.action, approval, sdk, progress)
        if args.action == "quarantine":
            quarantine.isolate(paths, file, history, vars(args), sdk, progress)
        waiting = None
        if args.action in ("resume", "upload", "launch"):
            waiting = stages.resume(paths, file, history, sdk, verifier, progress, timeout=args.wait,
                                    hold_frame=hold_frame)
        verified = ledger.load(file)[-1]
        stage = verified["history"][-1]
        held = len(verified.get("isolation", {}).get("entries", {}))
        quarantined = stage in (quarantine.PENDING, quarantine.TERMINAL)
        summary = dict(status="pending" if waiting else "partial" if held or quarantined else "ok",
                       stage=stage, waiting=waiting,
                       batch=verified["plan"]["number"], pages=len(verified["plan"]["keys"]),
                       intent=stages.ticket(verified), report="runs/diagnostics/PATR-13/campagna.json",
                       completed=stage == "cleaned" and not held, receipts=verified.get("retired"),
                       comparison=verified.get("compared"))
        if held:
            summary.update(held=held, held_path="runs/diagnostics/PATR-13/raw-hold.zip")
        if quarantined:
            summary.update(quarantined=summary["pages"], transfer="unknown")
        progress.finish(status="partial" if waiting or held or quarantined else "success",
                        details=f"fase={stage} pagine={summary['pages']} sospese={held} pendente={bool(waiting)}")
        return summary


def main(argv=None, **options):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("status", "prepare", "upload", "launch", "resume", "quarantine"))
    parser.add_argument("--intent")
    parser.add_argument("--hold-frame", help="Consent digest for exact rejected keys on a downloaded batch.")
    parser.add_argument("--owner-only", action="store_true")
    parser.add_argument("--no-active-events", action="store_true")
    parser.add_argument("--persistence-checked", action="store_true")
    parser.add_argument("--http-error", action="store_true", help="Attest failed upload before any launch.")
    parser.add_argument("--replay-checked", action="store_true", help="Attest exact local five-file replay.")
    parser.add_argument("--renew-session", action="store_true",
                        help="Allow a short-lived access token in SDK process memory only if needed.")
    parser.add_argument("--sdk-python", default="python")
    parser.add_argument("--wait", type=int, default=0, help="Maximum monitoring time in seconds.")
    parser.add_argument("--verbose", action="store_true")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args(argv)
    setup_logging(args.verbose)
    start = monotonic()
    try:
        need(0 <= args.wait <= 3600, "invalid_wait")
        options.setdefault("root", Path.cwd())
        report = run(args, **options)
        code = {"pending": 2, "partial": 3}.get(report["status"], 0)
    except KeyboardInterrupt:
        report, code = {"status": "cancelled"}, 130
    except Exception as exc:
        reason = str(exc) if isinstance(exc, Hold) else type(exc).__name__
        report, code = {"status": "hold", "reason": reason}, 1
    logger.log(logging.WARNING if code in (2, 3) else logging.ERROR if code else logging.INFO,
               "Medium | esito=%s durata=%.1fs pagine=%d sospeso=%d errori=%d reinvii=0",
               report["status"], monotonic()-start, report.get("pages", 0), report.get("held", int(code == 2)),
               int(code == 1))
    if args.json:
        print(json.dumps(report, sort_keys=True))
    else:
        text = f"Medium {report['status']} {report.get('stage', '')} pagine={report.get('pages', 0)}"
        for field in ("report", "intent", "reason", "waiting", "held", "held_path", "quarantined", "transfer"):
            if report.get(field):
                text += f" {field}={report[field]}"
        if report.get("receipts"):
            text += f" lette={report['receipts']['read']} senza_testo={report['receipts']['no_text_recognized']}"
        print(text)
    return code
