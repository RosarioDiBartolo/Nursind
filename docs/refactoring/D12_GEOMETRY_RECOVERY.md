# D12 — Bounded geometry ROI recovery

No automatic extraction, parser or Workspace publication. The runner consumes
a completed sealed census plus the installed exact-revision geometry cache.
It is intentionally unavailable on partial census or stale cache. Both inputs
are checked by exact file hashes, then each canonical gap, Effective payload,
frozen source/layout, Parsed payload, source row history, READY stream and lot
manifest are sealed in the task. Recheck before any OCR; budget-deferred tasks are not reread from Workspace. The source must resolve
to its original content-addressed verified PDF. Do not retry unknown rotation,
semantic/native/high-confidence/qualified/likely represented evidence, or
regions whose padded crop risks neighboring tokens or the page boundary. Only READY/REVIEW_REQUIRED pages with a measured percentage-scale OCR token below 65 and HIGH independent geometry or an exact existing OCR recovery ROI are eligible. Explicit BLOCKED/EXCLUDED/CLOSED_WITH_LIMITATIONS, known clipping/degradation/readability limitations, native text, unknown/deskewed transforms, ambiguous day/direction, no clock-like glyph shape, MEDIUM/LOW and likely represented hypotheses remain HOLD. Do not equate HOLD with absence. No visual proof is invented.

Run plan-only (default); it returns counts by QUEUED/HOLD/reuse disposition
and writes a new diagnostic plan. It never invokes CellReader. Example:

py src/scripts/recover_geometry_regions.py --workspace runs/.workspace.sqlite --cache runs/.geometry-gaps.sqlite --cache-sha <cache SHA> --census runs/diagnostics/expected-punch-full-census-20261226/rev3359/census.sqlite --census-sha <sealed census SHA> --revision 3359 --out runs/diagnostics/geometry-recovery-pilot-rev3359

After reviewing the exact plan add:
--execute --max-reads 30 --max-historical 30 --history-root runs/diagnostics/d11-rollout-20261226/b1-row-token-recovery/pages --history-root runs/diagnostics/d11-rollout-20261226/b2-row-token-recovery/pages

Deterministic round-robin both blocks and lots, stable exact source/region
identity. The 30 limit counts new local ROI attempts, not the two local
recognizer variants per ROI. A separate bounded historical receipt cohort
reuses exact old raw+contrast outputs by sealed checkpoint SHA, old input
identity, exact same word text and bbox. A historical claim whose full receipt
is missing remains HOLD; it is not silently selected for reread. Multiword
partial prior receipts do not certify the whole region. A single CellReader
is reused; existing local-model preflight forbids missing model downloads.

Exact overlapping geometry and low-confidence causes are one ROI; strict
subset regions are deferred to the parent; independent gap proofs remain
separate. The runner never opens other low-confidence tokens, scans a full
document OCR, adjudicates a tuple-only match, or closes a gap. Every complete
or failed attempted region has an immutable checksum-bound checkpoint.
Re-running the same scope and output directory resumes without rereading
existing checkpoints; changing scope requires a new output directory.
Root report contains counts, elapsed time, new-read seconds/ROI, and checkpoint
references. A missing PDF stays HOLD; a changed revision stops execution.

A proposal contains both raw/contrast text+confidence, canonical task and
predecessor hashes, original candidate tokens/boxes, optional proposed literal
and explicitly observed E/U clock hypothesis. Correlated local OCR agreement
is not an independent visual reading. All proposals have admission
HOLD_VISUAL_OR_INDEPENDENT_PROOF and unresolved per-gap proof requirements.
Use exact physical evidence and existing protected scoped or derived-page
reprocess admission for a subsequent candidate, after separately comparing
all prior READY IDs and full values, source histories, gaps and untouched
siblings. This tool is not an admission bundle generator and never rewrites
a layout, passes a parser version, or applies historical OCR raw text blindly.

Calibration on the independent 16-page purposive visual cohort: all 16 HOLD under these generic gates (including all 6 confirmed non-punch and 4 true missing literal cases). This is an intentionally conservative **local reread** eligibility gate, not evidence that these pages are complete. Missing literal cases require semantic or geometry/rotation reconciliation, and no family-specific labels are trained on the visual cohort.
