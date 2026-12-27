# Analyze Documents: regional recovery adapter

Read-only adapter: `iter_recovery_receipts(block=..., runs_root=Path(...), revision=...)`.
It emits exact sealed historical default/high regional attempts and new orientation-bound attempts.
The consumer checks current Effective page hash, source/layout digest and predecessor. The
adapter never marks a gap closed merely because two OCR variants agree. It preserves target
gap IDs, exact coordinates, evidence, and file/internal seals separately.

Sealed historical triage: 392 strict high rotation-only candidate regions in 249 Blocco 1 pages;
98 in 64 Blocco 2 pages. Only after exact source, layout, current Effective page, historical
Extract checkpoint, zero-orientation geometry proof, row/date evidence, overlap and prior receipt
gates may a region be planned. Historical 0 is not assumed. Exact journal entries for known
actions are rebound to changed documents, ambiguous actions block the affected lot; unknown or
incomplete journal blocks the run. Raw and contrast local OCR is not a full-page OCR. Agreement
must contain explicit E/U in both variants before a hypothesis is made. Unknown direction is
not inferred; all suggestions still need independent visual verification. Prior exact or overlapping
physical reads are not repeated. Fully degraded or unknown source/layout remain HOLD.

The following one-line PowerShell command performs a bounded preflight (no OCR), change the
block to 'Blocco 2-input' for a second parallel job. Replace revision/cache SHA with exact live
current values; keep original historical census/triage checksums. Remove --inspect-only when
creating a plan. Append --execute to perform local reads, with no operational publication.
Default limit=400 pages (enough entire cohort), max-new=500 reads; optional --offset/--limit can
split deterministic page order without rereading completed region checkpoints.

```powershell
.venv/Scripts/python src/scripts/recover_analysis_regions.py --workspace runs/.workspace.sqlite --revision 3363 --cache runs/.geometry-gaps.sqlite --cache-sha bbb08e1e3be6c8cd5cf6370ff4816542b9f94fc14be5611b2f08a1e7493f4444 --census runs/diagnostics/expected-punch-full-census-20261226/rev3359/census.sqlite --census-sha fad36a06f8a111a396b3cba787b59e3d8bcca41cadb1f699b69984e0a696ca07 --triage runs/diagnostics/expected-punch-full-census-20261226/rev3359/high-confidence-target-triage.json --triage-sha 155bf53fba46e578e5ef5e4e8bfb779c021aae08cb8ea273f74fc9f325dd83ae --block 'Blocco 1' --inspect-only
```

Receipts: runs/diagnostics/adaptive-coverage-20261226/d12-analysis-recovery/{block}/regions.
A revision drift aborts current publication/report and retains completed exact local receipts.
Next current-revision run may reuse them only if current target and predecessor still match.
No parser/Extract policy changed.
