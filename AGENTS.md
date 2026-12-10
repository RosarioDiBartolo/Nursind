# READ .github\copilot-instructions.md

## Shared Logic First
- Prefer shared utilities over copy/paste logic.
- Before adding new helpers, search for existing implementations under `src/core`.
- If logic is used by 2 or more files, extract it into a shared module and reuse it.
- Keep CLI files thin: argument parsing + orchestration only. Move business logic into importable functions.
- Treat `src/scripts/` as direct entry points and `src/core/` as the only shared implementation namespace.

## Discovery Protocol (Required Before New Helpers)
- Run these searches before adding any helper/feature implementation:
  - `rg -n "keyword|synonym|feature_name" src docs`
  - `rg --files src | rg "service|parser|helper|runtime|utils"`
  - `rg -n "def .*candidate_name|class .*candidate_name" src`
- Then read the nearest matching module under `src/core/`.
- In PRs, confirm the discovery protocol was run and shared logic was reused where available.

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

## Commit Workflow
- After any substantial code change, propose a descriptive commit message that summarizes the actual changes.
- Do not create a commit for substantial changes until the user explicitly confirms they are satisfied and wants the commit created.

## Operational Shift Counts
- Save operational count runs, such as Ragusa and Pisa, under `runs/<run-name>/`. Set `pipeline.base_output_dir` to that folder for the run's configurations.
- Keep the count spreadsheets, coverage reports, and artifacts needed to verify the results together. Use temporary storage for pilots and tests, and remove them when the run is complete.
