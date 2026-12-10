"""Prepare, resume and collect one lot's AI review batches."""
import argparse
import asyncio
import sqlite3
from pathlib import Path
from contextlib import closing

from _bootstrap import bootstrap
bootstrap()
from core.drive.logging_utils import setup_logging
from core.integration.automation import browser
from core.integration.automation.downloads import reconcile
from core.integration.automation.orchestrator import operate, finish_lot
from core.integration.automation.queue import Queue
from core.integration.automation.pacing import validate_delay
from core.integration.review import select_lots
from core.pipeline.progress import progress_operation
from core.pipeline.task_store import run_lease
from core.semantic.cli import add_scope, add_json_option, print_result


def main(argv=None):
    cli = argparse.ArgumentParser(description=__doc__)
    add_scope(cli, require_lot=True)
    add_json_option(cli)
    cli.add_argument("--verbose", action="store_true")
    cli.add_argument("--foreground", action="store_true",
                     help="Explicitly activate tabs and serialize UI interactions; default: no forced focus")
    cli.add_argument("--project-url")
    cli.add_argument("--cdp-endpoint", help="Local Chrome CDP endpoint; default: auto-discovery")
    cli.add_argument("--chrome-user-data-dir", type=Path,
                     help="Optional Chrome user data directory for endpoint discovery")
    cli.add_argument("--browser-check", action="store_true",
                     help="Connect and verify the project only; never submit or ingest")
    cli.add_argument("--downloads", type=Path, default=Path.home() / "Downloads")
    cli.add_argument("--dispatch-workers", type=int, default=1)
    cli.add_argument("--watch-workers", type=int, default=1)
    cli.add_argument("--download-workers", type=int, default=2)
    cli.add_argument("--dispatch-delay", type=float, default=15,
                     help="Seconds between dispatch attempts per worker (default: 15)")
    cli.add_argument("--watch-delay", type=float, default=5,
                     help="Seconds between conversation checks per worker (default: 5)")
    cli.add_argument("--download-delay", type=float, default=5,
                     help="Seconds between acquisitions per worker (default: 5)")
    cli.add_argument("--navigation-delay", type=float, default=3,
                     help="Minimum seconds between explicit navigations across all tabs (default: 3)")
    cli.add_argument("--max-inflight", type=int, default=0,
                     help="Maximum outstanding generations; 0 means no local cap")
    cli.add_argument("--limit", type=int, help="Maximum new dispatch attempts; 0 monitors existing chats only")
    cli.add_argument("--initial-delay", type=int, default=180)
    cli.add_argument("--interval", type=int, default=60)
    cli.add_argument("--max-wait", type=int, default=1800,
                     help="Review age after which checks use progressive retry backoff")
    cli.add_argument("--authorized-browser", action="store_true",
                     help="Enable browser automation only where expressly permitted by the service")
    cli.add_argument("--authorized-download", action="store_true",
                     help="Enable automated UI downloads only where expressly permitted")
    cli.add_argument("--queue-only", action="store_true")
    cli.add_argument("--status", action="store_true")
    cli.add_argument("--attach", nargs=2, metavar=("BATCH", "CHAT_URL"))
    cli.add_argument("--retry-unsent", metavar="BATCH",
                     help="Operator confirms no turn was sent; reset one uncertain batch only")
    cli.add_argument("--retry-downloads", action="store_true",
                     help="Monitor all existing uncollected chats; never submit or ingest")
    cli.add_argument("--no-ingest", action="store_true")
    args = cli.parse_args(argv)
    setup_logging(args.verbose)
    if (min(args.dispatch_workers, args.watch_workers, args.download_workers) < 1
            or args.dispatch_workers + args.watch_workers > 10 or args.download_workers > 10
            or min(args.initial_delay, args.interval, args.max_wait) <= 0):
        cli.error("Worker positivi, massimo 10 schede invio/controllo e 10 download; intervalli positivi")
    try:
        for seconds in (args.dispatch_delay, args.watch_delay, args.download_delay,
                        args.navigation_delay):
            validate_delay(seconds)
    except ValueError:
        cli.error("I delay devono essere finiti e non negativi, in secondi")
    if args.max_inflight < 0:
        cli.error("--max-inflight deve essere non negativo (0 = nessun limite locale)")
    if args.limit is not None and args.limit < 0:
        cli.error("--limit deve essere non negativo")
    if args.retry_unsent and (args.authorized_browser or args.browser_check or args.status
                              or args.queue_only or args.attach):
        cli.error("--retry-unsent va eseguito separatamente dopo verifica manuale")
    if args.browser_check and (not args.authorized_browser or args.status
                               or args.queue_only or args.attach):
        cli.error("--browser-check richiede --authorized-browser e nessun altro modo operativo")
    if args.authorized_download and not args.authorized_browser:
        cli.error("--authorized-download richiede --authorized-browser")
    if args.retry_downloads:
        if (not args.authorized_browser or not args.authorized_download or args.browser_check
                or args.status or args.queue_only or args.attach or args.retry_unsent):
            cli.error("--retry-downloads richiede browser e download autorizzati, senza altri modi operativi")
        if args.limit not in (None, 0):
            cli.error("--retry-downloads non consente nuovi invii")
        args.limit = 0
        args.no_ingest = True
    try:
        lot, root = next(iter(select_lots(args.run, args.lot).items()))
        directory = root.parent / "review"
        if args.status:
            result = Queue.read_summary(directory / "queue.sqlite")
            summary = " | ".join(f"{k}={v}" for k, v in result["counts"].items())
            print_result(result, f"review automation | {summary} | db={result['database']}",
                         full_json=args.json)
            return 0
        directory.mkdir(parents=True, exist_ok=True)
        with run_lease(directory / ".orchestrator.lock"), closing(Queue(directory / "queue.sqlite")) as queue:
            with progress_operation(f"Review Automation | {args.run} | {lot}") as progress:
                queue.sync(args.run, lot)
                queue.recover()
                reconcile(queue, args.downloads)
                if args.retry_unsent:
                    queue.retry_unsent(args.retry_unsent)
                    progress.finish(details=f"batch={args.retry_unsent} | ripristinato PENDING")
                    print_result({"batch": args.retry_unsent, "state": "PENDING"},
                                 f"{args.retry_unsent} | PENDING", full_json=args.json)
                    return 0
                if args.attach:
                    name, url = args.attach
                    if not browser.chat_url(url):
                        raise ValueError("URL chat non valido")
                    queue.attach(name, url)
                if args.authorized_browser and not (args.status or args.queue_only or args.attach):
                    if not args.project_url:
                        cli.error("--project-url obbligatorio per il backend browser")
                    async def run():
                        slots = args.watch_workers + (args.dispatch_workers if args.limit != 0 else 0)
                        async with browser.browser_pool(args.project_url,
                                1 if args.browser_check else slots,
                                endpoint=args.cdp_endpoint,
                                user_data_dir=args.chrome_user_data_dir,
                                foreground_enabled=args.foreground,
                                navigation_delay=args.navigation_delay) as tabs:
                            if args.browser_check:
                                return False
                            paused = await operate(queue, tabs.pages, project=args.project_url,
                                downloads=args.downloads, delay=args.initial_delay,
                                interval=args.interval, max_wait=args.max_wait,
                                max_inflight=args.max_inflight,
                                download_enabled=args.authorized_download, progress=progress,
                                dispatch_limit=args.limit, dispatch_workers=args.dispatch_workers,
                                download_workers=args.download_workers,
                                dispatch_delay=args.dispatch_delay, watch_delay=args.watch_delay,
                                download_delay=args.download_delay)
                            tabs.retain = paused or any(
                                row["state"] in ("RUNNING", "READY", "UNCERTAIN")
                                for row in queue.rows())
                            return paused
                    with run_lease(Path.home() / ".nursind" / ".browser.lock"):
                        asyncio.run(run())
                    if args.browser_check:
                        progress.finish(details="connessione Chrome e composer verificati")
                        print_result({"browser_connected": True}, "Chrome CDP | verifica riuscita",
                                     full_json=args.json)
                        return 0
                result = finish_lot(queue, args.run, lot,
                    ingest=not (args.no_ingest or args.queue_only or args.status or args.attach
                                or args.limit is not None))
                complete = bool(result["total"]) and result["counts"].get("COLLECTED", 0) == result["total"]
                errors = any(result.get(key, {}).get("errors") for key in ("validation", "ingestion"))
                rejected = any(result.get(key, {}).get("rejected") for key in ("validation", "ingestion"))
                summary = " | ".join(f"{k}={v}" for k, v in result["counts"].items())
                progress.finish(status="failed" if errors else "partial" if rejected or not complete
                                else "success", details=f"{summary} | db={queue.path}")
                print_result(result, f"review automation | {summary} | db={queue.path}",
                             full_json=args.json)
                return int(bool(errors or rejected or (not complete and not (args.status or args.queue_only or args.attach))))
    except KeyboardInterrupt:
        return 130
    except (ValueError, KeyError, OSError, RuntimeError, sqlite3.Error) as exc:
        cli.exit(1, f"Review automation: {exc}\n")


if __name__ == "__main__":
    raise SystemExit(main())
