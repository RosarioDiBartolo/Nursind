# Review automation (single lot)

This optional local coordinator does not alter parsing or integration history.
It uses the canonical review batch inventory and collect service. It never
publishes operational files to GitHub. Start the pilot with a fresh lot, not LATINA.

## Local queue and downloads (no browser dependency)

From the repository root, with the environment active:

```powershell
$run = "runs/Blocco 2-input"
$lot = "BENEVENTO"
python src/scripts/review_orchestrator.py --run $run --lot $lot --queue-only
python src/scripts/review_orchestrator.py --run $run --lot $lot --status
python src/scripts/review_orchestrator.py --run $run --lot $lot --no-ingest
```

The queue lives at `review/queue.sqlite`. A returned CSV is saved beside its
ZIP under `review/batches/<batch>/<batch>.csv`. Download matching uses exact
filenames, ZIP template header and authorized page/revision references. Existing
submissions are never overwritten. The CLI collect service remains responsible
for individual proposal validation, dependencies, and accepted history.
A header-only result is valid as a submission.

Associate a known conversation (especially after an interrupted send):

```powershell
python src/scripts/review_orchestrator.py --run $run --lot $lot --attach batch_BENEVENTO_1 "https://chatgpt.com/c/CONVERSATION_ID"
```

Uncertain dispatches are never automatically resent. Inspect the conversation
and attach the actual URL. If the operator verifies that nothing was sent and
no conversation was created, close the unsent draft and reset only that batch:

```powershell
python src/scripts/review_orchestrator.py --run $run --lot $lot --retry-unsent BATCH_NAME
```

This command accepts only an UNCERTAIN batch without a registered URL. It never
submits or ingests. Do not remove the queue to force a retry. The default
invocation imports local downloads and invokes validation then collect only if
all published batches have a checked CSV. `--no-ingest` disables collection
into history. `--status --json` exposes the full queue; ordinary output is brief.
Collect remains idempotent and reports rejected proposals separately.

## Optional browser adapter

The experimental adapter uses only visible browser controls, not private
endpoints, cookies, or service-limit workarounds. **Use automated submission
or download only if explicitly permitted by the service and your data
processing authorization.** ChatGPT consumer terms restrict programmatic
extraction of output; the ordinary manual download + local import mode does
not need browser automation. The browser flags are not permission to bypass
terms or quotas. Do not submit personnel documents without authorization.

The browser adapter attaches to an existing, operator-approved Chrome session.
It does not launch a separate Chromium or change the browser's usual download
preferences. On Chrome 144+, enable remote debugging in
`chrome://inspect/#remote-debugging` and approve Chrome's connection dialog.
The default endpoint is discovered from Chrome's `DevToolsActivePort` file.
Only local endpoints are accepted. Never expose the debugging port to a network.
Existing personal tabs are not navigated or closed by the coordinator. It only
creates its own tabs. If a challenge or manual download is needed, those tabs
remain open; close them yourself when done before restarting a new run.

Set up an existing project for the chosen lot and supply its URL. The browser
adapter and live selectors have not been verified against production.

```powershell
python -m pip install --upgrade "playwright>=1.60"
python src/scripts/review_orchestrator.py --run $run --lot $lot --project-url "https://chatgpt.com/g/PROJECT_ID/project" --authorized-browser --browser-check
python src/scripts/review_orchestrator.py --run $run --lot $lot --project-url "https://chatgpt.com/g/PROJECT_ID/project" --authorized-browser --tabs 1 --limit 1 --no-ingest
```

The check command never uploads a batch or ingests. If auto-discovery fails,
provide `--cdp-endpoint http://127.0.0.1:PORT` using Chrome's actual debugging
port, or `--chrome-user-data-dir` pointing to the existing profile's user-data
directory. Login or CAPTCHA challenges must be handled manually; the coordinator
stops new work when a visible challenge is detected. No challenge-solving or
stealth mechanisms are used. After resolving a challenge, inspect any uncertain
batch and use `--attach` if an actual conversation was created.

Only where the provider explicitly authorizes automated download, add
`--authorized-download`. Otherwise download the file using the normal UI,
then run the local import command. Start with one tab to verify the UI and
generation behavior. The default is three tabs; maximum ten. Do not enable
`--reuse-tabs` unless a controlled pilot has confirmed that the service
preserves running generations after navigation and such usage is permitted.
`--max-inflight` bounds outstanding submissions separately from tab count.
The default is the number of tabs. For a pilot, `--limit 1` caps new dispatch
attempts across all workers, keeps existing revisions eligible for checking,
and disables ingestion for that execution. A bounded pilot on an incomplete
lot can return exit code 1 (partial). A service-limit alert suspends new sends;
resume manually after the service restores availability. No automatic retries
of uncertain requests. Initial check delay defaults to 180 seconds, subsequent
interval to 60 seconds, and maximum review wait to 1800 seconds.

The UI is subject to change; selector failures are recorded as uncertain rather
than triggering duplicate sends. Run the deterministic queue tests offline:

```powershell
python -m pytest tests/test_review_automation.py
```

Use `--limit 0 --no-ingest` with the authorized browser mode to monitor existing
RUNNING conversations only, without starting a new batch. Visible links matching
the expected CSV filename transition to READY in manual-download mode. Absence
of a stop button alone does not establish that generation has completed.

When expressly authorized, `--authorized-download --limit 0 --no-ingest`
rechecks existing READY conversations without sending new prompts. It uses
only a unique visible enabled `Scarica file` / `Download file` button after
recognizing the expected CSV link, and checks the exact filename in the configured local download directory and
CSV structure before publishing. If the button is absent or ambiguous, the
batch remains READY for manual download. Do not retry an uncertain click blindly.

The direct download adapter does not depend on Playwright download events. Set
`--downloads` to Chrome's actual download directory (default `~/Downloads`).
It waits up to 60 seconds for the exact CSV name, ignores numbered duplicates,
and requires two unchanged file observations two seconds apart and no matching
`.crdownload`. A missing or invalid file is not blindly downloaded again.

The direct button can expose a preview before starting the download. The
adapter allows at most two separate clicks, two seconds apart, reacquiring
the unique enabled button and checking for the expected local file or its
matching partial before the second click. Delayed downloads without a matching
partial may still produce a numbered duplicate; numbered copies are not
imported automatically. There is no third click or automatic retry.

Concurrent workers share an exclusive foreground interaction lock for prompt
preparation, send clicks and the two-stage download clicks. Generation and
filesystem waits remain concurrent. Keep Chrome accessible and avoid switching
tabs while a managed click is underway. Actionability errors are categorized
without printing raw DOM or document text. Uncertain downloads still require
manual inspection before reattaching or collecting; no force-click is used.

Each download click is preceded by a normal mouse hover and a 500 ms pause
within the foreground lock. Hover and click failures are logged separately;
no forced clicks are used.

Before looking for the first download button, the adapter hovers the exact
file-card preview control (`Apri l'anteprima di <filename>`), waits 500 ms,
and then resolves the unique enabled download button. A preview control alone
can also establish CSV availability. If the file card or button is missing,
use the normal manual download workflow; no forced click is used.

For an explicit operator recovery, `--retry-downloads` requires authorized
browser and download flags and implies `--limit 0 --no-ingest`. It selects only
existing READY chats, uncertain checks/downloads with a registered URL, and
interrupted recovery checks. Previously generic `check:*` errors are eligible
but still require the matching CSV to be visible before any download action.
It preserves URLs and submission timestamps and never submits new prompts.
The download action is now normal keyboard Enter on a visible enabled button
after the file-card hover, not a forced click. Inspect any ambiguous earlier
attempt before opting into recovery. Local CSV conflicts are not retried.

On navigation to a saved conversation, the watcher waits up to 20 seconds
for rendered evidence (the exact CSV link/card or a visible generation
indicator), polling once per second. It proceeds as soon as evidence appears;
DOM content loaded alone is not treated as conversation readiness. Later checks
on the same already-open page do not add this initial wait. If no evidence
appears, the usual bounded review polling continues.
