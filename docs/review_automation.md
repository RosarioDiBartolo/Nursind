# Review automation (single lot)

This optional local coordinator uses the canonical review batch inventory and
collect service. It does not change parsing or publish personnel documents to
GitHub. The durable queue is stored at `review/queue.sqlite`.
Existing queues migrate in place; URLs, attempts and CSVs are preserved.

## Local queue, status and manual downloads

From the repository root with the environment active:

```powershell
$run = "runs/Blocco 2-input"
$lot = "BENEVENTO"
python src/scripts/review_orchestrator.py --run $run --lot $lot --queue-only
python src/scripts/review_orchestrator.py --run $run --lot $lot --status
python src/scripts/review_orchestrator.py --run $run --lot $lot --no-ingest
```

Status reads the existing SQLite database in read-only mode, without the
coordinator lease, recovery or file reconciliation. It can be run while a
coordinator is active. Add `--json` for per-batch states, errors, checks,
submission attempts, retry counts and next check times. Initialize the queue
first if it does not exist. Queue-only and local import still acquire the
exclusive writer lease.

A CSV is published beside its ZIP under `review/batches/<batch>/<batch>.csv`.
Matching uses the exact filename, ZIP template header and authorized
page/revision references. Existing submissions are never overwritten; a
header-only result is valid. The collect service remains responsible for
individual proposal validation, dependencies and accepted history.
Validation and ingestion run only after all published batches are collected,
unless disabled by `--no-ingest` or a bounded/monitor-only invocation.

Unknown dispatch outcomes are never automatically resent. Inspect the
conversation and attach its URL if known:

```powershell
python src/scripts/review_orchestrator.py --run $run --lot $lot --attach batch_BENEVENTO_1 "https://chatgpt.com/c/CONVERSATION_ID"
python src/scripts/review_orchestrator.py --run $run --lot $lot --retry-unsent BATCH_NAME
```

Use the second command only after verifying that no message was sent and no
conversation was created, and after closing any unsent draft. It accepts
only an UNCERTAIN batch without a registered URL. Never delete the database
to force a retry.

## Optional authorized browser adapter

The experimental adapter uses visible browser controls, not private endpoints,
cookies or service-limit workarounds. **Use automated submission or download
only when expressly permitted by the service and your data-processing
authorization.** ChatGPT consumer terms restrict programmatic extraction of
output; normal manual download and local import do not require browser
automation. Authorization flags do not bypass terms or quotas. Do not submit
personnel documents without authorization.

The adapter attaches to an existing, operator-approved Chrome session via
local CDP. It does not launch separate Chromium, change download preferences,
or navigate or close personal tabs. Chrome 144+: enable remote debugging in
`chrome://inspect/#remote-debugging` and approve Chrome's connection dialog.
Default discovery uses the local DevToolsActivePort file. Alternatively supply
`--cdp-endpoint http://127.0.0.1:PORT` or
`--chrome-user-data-dir`. Never expose the debugging port to a network.

Before enabling a full run, verify the live selectors and confirm in a
controlled, permitted pilot that a generation survives navigation away from
the conversation. The sender now reuses its own tab immediately after
confirmation by default.

```powershell
$project = "https://chatgpt.com/g/PROJECT_ID/project"
python -m pip install --upgrade "playwright>=1.60"
python src/scripts/review_orchestrator.py --run $run --lot $lot --project-url $project --authorized-browser --browser-check
python src/scripts/review_orchestrator.py --run $run --lot $lot --project-url $project --authorized-browser --max-inflight 1 --limit 1 --no-ingest
```

Only where the provider explicitly authorizes automated downloading, add
`--authorized-download`. Otherwise use manual download and local import.

## Independent roles and controls

- Dispatcher: one dedicated reusable tab by default. Claims PENDING batches
  without registered URLs, uploads ZIP and prompt, confirms the message and
  persists the chat URL. No wait for the review to finish. Once the sending
  phase ends, its tab joins the watcher pool.
- Watcher: one independent tab by default. Checks all due registered chats
  without a collected CSV, including uncertain prior checks/downloads or
  sends with a known URL. Never resubmits a prompt. In manual-download mode,
  READY awaits the operator instead of repeatedly polling the same link.
- Download manager: two independent consumers by default, using isolated
  temporary tabs and exact-name local file publication. Does not occupy a
  sender or watcher tab while waiting for the local transfer.

`--dispatch-workers 1 --watch-workers 1 --download-workers 2` are the defaults.
Workers are positive integers; the sender and watcher tab total is at most
ten, with up to ten additional download tabs. Monitor-only runs open only
watcher tabs. `--max-inflight 0` means no local generation cap, not permission
to exceed provider limits. A positive cap limits outstanding generation
slots; ready/queued/active transfers do not consume them. Unknown sends
count conservatively against a finite cap. `--limit N` limits new send
attempts across all dispatchers and disables ingestion; zero monitors only.
The old shared-tab and optional tab-reuse switches are removed.

```powershell
python src/scripts/review_orchestrator.py --run $run --lot $lot --project-url $project --authorized-browser --authorized-download --dispatch-workers 1 --watch-workers 1 --download-workers 2 --max-inflight 0
python src/scripts/review_orchestrator.py --run $run --lot $lot --project-url $project --authorized-browser --authorized-download --limit 0 --no-ingest
```

The second command monitors all known unfinished chats, not just recent
failures. The retained operator shorthand `--retry-downloads` is equivalent
to monitor-only with authorized downloads and no ingestion.

## Local pacing

The CLI provides four independent delays in seconds (fractional values are
accepted): 

- `--dispatch-delay 15`: pause between dispatch attempts per sender, including
  uncertain attempts, when more sends remain.
- `--watch-delay 5`: pause between checks per watcher, including failed checks.
- `--download-delay 5`: pause between acquisitions per download consumer.
- `--navigation-delay 3`: shared minimum spacing between starts of explicit
  browser navigations, including initial project access and temporary download
  tabs. Redirects, service-generated requests and normal UI clicks are not
  independently rate-limited by this navigation gate.

Values must be finite and non-negative. Zero disables only the corresponding
local delay, not any provider restriction. The worker delays are additive to
the existing scheduling/backoff rules, not a replacement for them. The
navigation gate uses a monotonic clock and does not hold a lock during the
page load. Waiting workers are cancelled on a detected service pause.
Explicit HTTP 403/429 navigation responses also pause the automation; do not
automatically retry refused requests. These defaults are conservative local
spacing choices, not a guarantee of acceptance or permission.

## Retry and safety behavior

The first check is scheduled after 180 seconds by default. Regular checks
are 60 seconds apart. Transient errors, failed downloads, missing controls
and reviews older than `--max-wait` (default 1800 seconds) receive persisted
exponential backoff from the normal interval, capped at five minutes (or
the interval itself if greater). The age threshold no longer abandons the
chat. Watchers remain alive for scheduled retries until collection, manual
blocking conflicts, operator stop or a service pause. Restarting recovers
interrupted sends/checks/transfers without losing known URLs. New sends are
never used as a retry for an existing conversation.

A CAPTCHA, login verification or service-limit alert pauses all workers.
Complete the challenge manually and restart only when the service permits.
No challenge solving, stealth, or automatic limit recovery is implemented.
Tabs containing a challenge or unfinished generation may remain open.

Before each new download attempt, recheck the registered conversation and
the expected filename. The unique visible CSV link or preview may be opened
once per attempt. Select only a visible, enabled, unique download control
inside the matching named viewer. If a click starts a direct download, no
second click is needed. A newly opened chat has up to 12 seconds to stabilize and hydrate.
The adapter compares the conversation ID on the trusted HTTPS ChatGPT origin,
not the full route, query or fragment. Project-to-canonical redirects for the
same ID are accepted; a different or missing ID is never inspected or clicked.
Diagnostic logs report route categories and missing/different identity without
exposing raw URLs. A viewer has up to 10 seconds for a unique enabled action. An ambiguous
control never authorizes a click. A later retry is a fresh check, not an
immediate repeated click. By default Playwright uses normal UI interactions
without explicitly bringing each tab to the foreground or serializing separate
tabs. Chrome itself may still activate newly created tabs or show dialogs.
Use `--foreground` if a permitted local pilot demonstrates that background
controls do not work reliably; this restores explicit tab activation and
serialized foreground UI interactions. Do not retry an uncertain send merely
because focus was unavailable. No automatic replay of ambiguous clicks.
Generation, polling, and local file waits remain concurrent.

Local transfers use exact filenames; numbered duplicates are ignored.
A partial .crdownload or an existing exact-name file prevents another
download click. Two unchanged observations two seconds apart are required
before publication; the wait is at most 60 seconds. Local CSV conflicts
are preserved and marked for manual attention rather than overwritten or
automatically deleted. Move an invalid file out of the expected location
after inspection; the registered conversation becomes eligible again.
An interrupted download that finishes locally can be reconciled without
another click.

Run the deterministic regression suite offline:

```powershell
python -m pytest tests/test_review_automation.py
```

The production browser adapter and navigation behavior require a permitted
local pilot; passing mocked tests does not establish service authorization.
