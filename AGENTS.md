# READ .github\copilot-instructions.md

Prima di assegnare o iniziare un incarico Nursind, leggere le [regole condivise di coordinamento](recovery/coordinamento_agenti.md) e il registro locale `recovery/PROBLEMI.md`.

 

## File Design Preferences
- Prefer small files with high cohesion and a single clear purpose.
- Keep modules functional and as independent as practical; avoid unnecessary coupling across files.
- Split code by logic boundaries (parsing, transformation, I/O, orchestration) instead of by convenience.
- Maximum 3 responsibilities per file/module; if a 4th appears, split the file.
- When a file grows mixed responsibilities, split it into focused modules with explicit interfaces.

## Mandatory Progress Logging (All Scripts and Tools)
- Every new or modified script, CLI command, pipeline step, operational tool, migration, batch job, and server-side long-running operation MUST provide useful progress logging by default at INFO level. This is a mandatory acceptance criterion, not an optional verbose feature.
- Log the operation name, scope (run/lot/stage and safe identifiers), input size when known, and start of each meaningful phase. For measurable work, log completed/total, percentage, elapsed time, and stage-local ETA when reliable; for unknown totals, log processed counts and elapsed time without inventing percentages or estimates.
- Emit a progress update at least every 15 seconds during long-running operations, including while waiting for workers, I/O, OCR, network, locks or retries. Report the actual waiting state and time elapsed even if no item has completed. Never imply that work advanced when it did not.
- Include relevant counters for succeeded, skipped, failed, retried and pending items; distinguish cache hits and reused artifacts from newly processed work when relevant. Emit a final summary with counts, duration, output paths and explicit success, partial completion, cancellation or failure status. Report completion only after outputs are successfully published.
- Use `logging.getLogger(__name__)` and the existing logging configuration (`core.drive.logging_utils.setup_logging`). Reuse `core.pipeline.completion.track_progress` and `completed_with_progress` where applicable; extend shared helpers rather than duplicating progress logic. Keep routine progress at INFO, diagnostic detail at DEBUG, recoverable issues at WARNING, failures at ERROR. Keep machine-readable stdout contracts intact by writing logs to stderr.
- Throttle repetitive messages, aggregate parallel worker progress at the coordinator, and ensure failures and timeouts are visible without flooding the terminal. Do not log credentials, employee names, raw document text, or other sensitive data.
- For every new or modified executable workflow, verify visible progress in the normal non-verbose mode, including a slow/stalled operation, partial failure and final summary where applicable. When touching a legacy script lacking these logs, add them as part of the change. Do not mark the work complete if its progress reporting is missing.

## Mandatory Concise CLI Output
- Default CLI output must be a short human-readable outcome with relevant counts and artifact/report paths. Never dump a complete manifest, document, review, or per-item result list to the terminal by default, even with `--verbose`.
- Commands that produce structured results must offer explicit `--json` for full machine-readable stdout. Save detailed results to their designated artifacts/reports by default; keep progress and diagnostics on stderr. Document changes to existing stdout contracts and test default, verbose and JSON modes.
- Keep failure/partial status and exit codes accurate; aggregate repetitive errors and point to the detailed report rather than printing every record.

## Simplification First
- Prefer a net reduction in code when replacing workflows. Delete superseded commands, implementations and obsolete tests rather than adding compatibility paths, unless explicitly required.
- Preserve operational data and accepted integrations; regenerable intermediate artifacts may be replaced.
- Never weaken validation, integrity or regression coverage just to reduce line count.
- Treat one-off implementation probes, testing scripts and version-specific benchmarks as temporary. Prefer temporary directories and existing test/diagnostic entry points. Remove temporary scripts, outputs and obsolete command references once the experiment has been evaluated or superseded; retain only reusable operational diagnostics and regression tests that protect current behavior.
- Review related scripts and documentation for obsolete or duplicated tooling when changing a workflow; remove verified dead tools as part of the change, without deleting operational inputs, accepted integrations or active diagnostics. Preserve reproducibility through Git history and concise result notes, not permanent one-off executables.

 
## Operational Shift Counts
- Save operational count runs, such as Ragusa and Pisa, under `runs/<run-name>/`. Set `pipeline.base_output_dir` to that folder for the run's configurations.
- Keep the count spreadsheets, coverage reports, and artifacts needed to verify the results together. Use temporary storage for pilots and tests, and remove them when the run is complete.
## Execution and context budget
- Read required guidance once. Narrow subsequent reads to relevant symbols, diffs and failing cases. Run focused tests during development and required broader checks on a stable revision.
- Run routine commands yourself. Prefer background execution with completion notifications for unattended work. Delegate long, monitoring-heavy operations to the user early (real OCR benchmarks, bulk runs, large migrations or downloads) when this saves supervision. Consider output volume and dependencies as well as runtime.
- For each handoff give one verified, copyable command, working directory, revision, scope, expected report path and success criteria. Ask for a completion signal only. Check for an existing run first. Isolate inputs, code and outputs from concurrent edits and writes. Keep authorization and operational safeguards in force.
- Continue all independent work immediately, including fixtures, tests, documentation and diff review. Defer only decisions that require the result. Avoid repeated polling and log reads. Check on completion or when the result becomes necessary. Program INFO heartbeats remain mandatory.
- Read the persisted summary first, then only relevant errors or samples. Verify revision, scope, exit status and completeness before accepting results. If inaccessible, request only the missing summary or diagnostic excerpt. Record the next action and exact blocker if no independent work remains.
- Pending acceptance checks must stay explicit. Push tested, scoped work to the working branch as required below, keep validation pending and do not claim completion or integrate dependent changes until required checks pass.

## Mandatory Git Commit and Push

Every agent that modifies the repository MUST commit and push its changes to GitHub before concluding its task.

- Review the working tree and the final diff.
- Run the relevant tests and validation checks.
- Create descriptive, logically scoped commits.
- Include only changes related to the assigned task.
- Push all resulting commits to the appropriate remote branch.
- Verify that the push succeeded.
- Report the commit hash, target branch, test results, and push status in the final response.

Agents MUST NOT commit credentials, secrets, sensitive operational data, temporary artifacts, or unrelated user changes.

If commit or push fails, investigate and attempt to resolve the issue without destructive operations. If the failure cannot be resolved, explicitly report the blocker.

A task involving repository modifications MUST NOT be declared complete until its changes have been successfully committed and pushed.
