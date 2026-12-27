# D12 — Full strict-high ROI continuation

Separate opt-in continuation of the existing high-confidence malformed-clock
runner, not a new parser or an altered confidence gate. Existing low/high
policy source files stay byte-identical; exact completed pilot task and
checkpoint identities remain valid.

The full candidate universe is only records whose sealed triage decision is
LOCAL_ROI_RECOVERY_CANDIDATE_NEW_HIGH_POLICY_REQUIRED (146 records at 3359),
not all 4,326 high-confidence records. Recheck the same original high-task
eligibility, exact source/layout/Effective/Parsed/READY/source-history and
manifest binding. Reuse all exact sealed pilot receipts, with untouched
checkpoint files. Partial/missing/changed pilot receipts fail closed rather
than becoming new reads. Distinct non-overlapping physical occurrences may
proceed; duplicate/overlapping source PDF page regions are held even across
rotations. Never rerun earlier exact historical receipt. New total cap <=146
and one bounded continuation output. Existing checkpoints resume without OCR,
one CellReader instance, preserve raw+contrast, no parser or publication.

If Workspace revision differs from the original census, use
--historical-revision <sealed old revision> and --revision <current revision>.
This is allowed only with current-revision refreshed cache, complete old
census, complete contiguous journal of narrowly supported manual_evidence
changes, and explicit exclusion of every affected lot. Unknown journal
actions, gaps, stale cache or changed exact frozen page/source/predecessor fail
closed. Keep historical receipts and original triage revision unchanged.
A prior checkpoint on an affected lot is held, not reread.

Plan-only default, no OCR or publication:

py src/scripts/recover_geometry_high_full.py --workspace runs/.workspace.sqlite --cache runs/.geometry-gaps.sqlite --cache-sha <current cache sha> --census runs/diagnostics/expected-punch-full-census-20261226/rev3359/census.sqlite --census-sha <census sha> --triage runs/diagnostics/expected-punch-full-census-20261226/rev3359/high-confidence-target-triage.json --triage-sha 155bf53fba46e578e5ef5e4e8bfb779c021aae08cb8ea273f74fc9f325dd83ae --pilot runs/diagnostics/high-confidence-geometry-pilot-rev3359 --pilot-plan-sha c4163f16bc8651508585f29a79fe724e2b619b9dfc95a35555a44845021d84ba --pilot-report-sha c99a5075bb3219e2d55d8c42a303892b6f82990cf10c9fc320e754ffeb707dd2 --historical-revision 3359 --revision 3361 --max-fresh 146 --out runs/diagnostics/high-confidence-geometry-full-rev3361

Add --execute after plan validation. Per-region result uses original
high_malformed schema and exact original task identity, separate continuation
report references old pilot checkpoints by checksum/file digest. All results
remain proposals pending independently verified literal and subsequent
protected scoped/derived-page admission; no event/gap/source modification.

If a later user edit interrupts the continuation, regenerate the current cache and rerun with the new --revision and --rebind-output using the same output directory. This archives the old plan and report; it only accepts a subset of prior exact task IDs, never new or changed tasks. Completed region checkpoint bytes remain untouched and reused.

The initial full-run wrapper policy 9ad8bfc6... has an explicit exact compatibility path for this checkpoint-only extension; original task policy and receipts are unchanged. Any other unknown wrapper policy is rejected. Migration without a revision change requires the exact same cache/tasks/holds/prior receipts.
