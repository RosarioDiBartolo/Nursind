# Coverage obligations v1 (Astra phases 4/5)

Proposal-only consumer of the revision-sealed Workspace projections, geometry census, Analyze Documents traces, visual census and parser replay. It does not activate a validator, apply any result, close a canonical gap, rerun OCR or modify AI/manual observations.

## Invariants

- Stable obligation IDs, source PDF digest, page number, exact layout hash and coordinate frame; unbound rotations are HOLD even when provisional visual alignment exists. An unbound bbox may be recorded only as diagnostic raster evidence, never as a recovery crop.
- Regions/occurrences are distinct obligations even when co-located; queue deduplication joins overlapping regions, including source aliases, without joining their semantic meanings. Known historical overlaps, changed layout, or unknown exact provenance remain HOLD; no automatic duplicate OCR reads. Four distinct crops per page maximum, budget overflow explicit.
- Visual `no_token_ink`, uncertain OCR token semantics, underrepresented token occurrences, geometry gaps and replay differences are separate evidence channels. A replay delta is a parser review proposal, not independent proof of a real punch. A missing result or an incomplete sidecar creates uncertainty, never READY.
- The existing adapter derives exact atomic requests from Analyze Documents and independently checked candidate geometry, with trace seals and prior receipt checks. Geometry/visual-only obligations do not masquerade as trace-bound requests; they require targeted binding or visual proof first.
- Every page has an explicit independent-coverage-unattested obligation until complete independent evidence exists. No-candidate pages remain INDETERMINATE; open region obligations recommend NEEDS_REVIEW, without mutating production delivery state. Historical READY is recorded separately.
- Positive obligation closure contract accepts only an independent exact occurrence/location with verified date/time/direction and physical anchor, an independently verified blank region, or a positive nonpunch role with evidence. Proof identity, region, source/geometry seal and artifacts must be explicit. The function validates the proof shape for future guarded admission, and this orchestration deliberately never auto-admits it.

## Read-only pilot

```powershell
$env:PYTHONPATH='src'; .venv\Scripts\python.exe src/scripts/coverage_obligations.py --revision 3505 --limit 30 --out runs/diagnostics/coverage-obligations-v1/pilot.sqlite --visual runs/diagnostics/visual-coverage-v1-rev3505/all.sqlite --replay runs/diagnostics/global-parser-replay/b1.sqlite --replay runs/diagnostics/global-parser-replay/b2.sqlite
```

Use a new diagnostics SQLite output for each snapshot, optionally `--block`. The CLI starts directly without `PYTHONPATH`, prints a concise result by default, and uses `--json` for the full summary; periodic phase/progress heartbeat logs are written to stderr (`--verbose` adds debug logs). Meta stores source seals and counts. `pages` retains zlib JSON per page; `queue` stores deduplicated bounded proposals. Each input must match exact Workspace revision and/or per-page hashes/trace seals; old Analyze Documents rows are not blindly accepted on newer revisions. In-progress journals are permitted for a limited pilot only; unavailable rows remain explicit HOLD/INDETERMINATE. The unrestricted census requires completed visual/replay producer journals covering the exact Workspace scope (including explicit HOLD receipts). No paid calls, OCR or production writes.

## Final census and bounded batches (after global producers complete)

When both global parser replays have finished and the global visual journal has `summary.status=COMPLETE`, run the exact same-seal census for all 72,590 pages; the scope intentionally includes existing READY pages. The invocation does **not** re-render or re-OCR. If interrupted, repeat the identical command with the same output: completed pages/checkpoints are retained, and the isolated `.receipts.sqlite` index verifies only newly changed receipt files. A changed Workspace, obligation/request/receipt policy, receipt inventory, or producer journal count must use a fresh output rather than silently accepting old coverage. This is intentionally conservative if producers are still running.

```powershell
$env:PYTHONPATH='src'; .venv\Scripts\python.exe src/scripts/coverage_obligations.py --revision 3505 --out runs/diagnostics/coverage-obligations-v1/full.sqlite --visual runs/diagnostics/visual-coverage-v1-rev3505/all.sqlite --replay runs/diagnostics/global-parser-replay/b1.sqlite --replay runs/diagnostics/global-parser-replay/b2.sqlite
```

The queue keeps up to four disjoint regions per page; exact trace-bound LOCAL_OCR takes priority over local ink checks, followed by geometry-only binding proposals. Parser differences, OCR evidence and visual no-token hypotheses remain separate. The meta `batch_plan` records the first 30 admissible region IDs, separate binding proposals, and total counts. Geometry-only binding proposals are intentionally not executable. No candidate becomes proof simply because it has been queued.

For an independent review of the exact selected batch (no OCR), once the full coverage census is complete:

```powershell
$env:PYTHONPATH='src'; .venv\Scripts\python.exe src/scripts/coverage_obligations.py --batch-journal runs/diagnostics/coverage-obligations-v1/full.sqlite --batch-offset 0 --max-seconds 900
```

A batch deferred by the time budget returns PARTIAL (exit code 2). The selected-batch report is persisted beside the journal as `<journal-stem>.batch-<offset>-<digest>.json`, including dry-run results. A later explicitly authorized local-only OCR execution may add `--execute-selected-local`, and advances through the deterministic queue with `--batch-offset 30`, `60`, etc. This uses the same adapter’s local reader and immutable proposal receipts, not an external AI service, and writes no canonical Workspace data. Explicit page and ROI IDs, exact trace/output/request, current page source/layout/predecessor, and prior receipt overlaps are rechecked before OCR; omitted or modified selections fail closed. Rerunning the same batch suppresses previously read regions. The final closure/publication requires independent proof and separate guarded admission; it is not done by this command.

## Pilot results (revision 3505)

- Matched visual/parser pilot: 30 pages, 14 had baseline READY; 14 unresolved replay differences and 16 indeterminate. 9,030 holds (Bologna orientation unbound), 14 parser rechecks, no eligible crop. No implication of incomplete or complete physical coverage from unbound frame.
- 9 Meyer pages, source PDF digest verified, 90° or 270° exact frame, all 9 old Analyze Documents traces independently verified current at revision 3505: 36 eligible local requests (17 local OCR / 19 local ink checks), 7 exact reads and 188 physical/lineage overlaps suppressed, 7 within-page overlaps suppressed, 513 pending budget; no OCR or production writes. Report: `runs/diagnostics/coverage-obligations-v1/bound-pilot-summary.json`.
