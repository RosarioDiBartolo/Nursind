# Functional page states

`core.semantic.page_state` is the canonical projection for Parsed and Effective.
The five states are mutually exclusive, with this precedence:

| State | Evidence | Review |
|---|---|---|
| BLOCKED | Technical blocker (extraction/parser failure or inconsistent source identity) | No |
| REVIEW_REQUIRED | An operational OPEN or CONFLICTING residual gap | Yes |
| EXCLUDED | Confirmed non-attendance with no active punch or unresolved limitation (or explicitly accepted exclusion) | No |
| CLOSED_WITH_LIMITATIONS | Operational gaps accepted or definitively unresolved | No |
| READY | No operational residual gaps; includes verified attendance without punches | No |

Original parser documentary labels (COMPLETE, PARTIAL, AMBIGUOUS,
UNRECOGNIZED, EMPTY_VALID, NON_ATTENDANCE) remain in `quality.documentary_state`
and `page_record.documentary_state`; these describe the source evidence, not
process admission. `quality.functional_state` and `page_record.quality_state`
carry the functional result. Graphic-only problems are diagnostic and never
block processing of semantically ready events.

Parsed creates gaps from parser evidence and OCR token/layout uncertainty.
Effective reconciles the existing gaps against final events, accepted manual
revisions and AI observations; a source mismatch or incompatible accepted
revision remains explicit. An empty AI reading is not proof of absence.
History remains immutable; exact recovered punches are redundant/confirmed,
and the original accepted observations remain available for audit.

Review `prepare`, `generate` and canonical export select REVIEW_REQUIRED in
the active Effective generation if it matches current Parsed, otherwise Parsed.
Explorer uses the same canonical projection, not a separate review heuristic.
Selection is pinned to the generation in the review export. Explicitly limited
scopes and Workspace previews are not a full canonical generation. The old
`--all-pages` switch is removed. Coverage and `gap_summary.json` (v3) provide
functional state counts alongside raw evidence and residual gap counts. Filtered
and Delivery continue to use final valid event semantics; a page under review
can contain useful, countable punches. A residual operational review without a proven missing punch is a high-priority `review_pending` page, not a counted missing punch. Conflicting gaps contribute to residual coverage.

## Blocco 1 engine migration (operator only)

From the repository root, using the existing virtual environment:

```powershell
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
$run = "runs/Blocco 1"
$lots = @("Bologna", "Grosseto", "La Spezia", "Mantova", "Meyer", "Pisa AOUP/2024", "Pisa AOUP/2026", "Pisa AUSL/2024", "Pisa AUSL/2026", "Pisa FTGM/2024", "Pisa FTGM/2026", "Ragusa/2025")
.\.venv\Scripts\python.exe src/scripts/run_pipeline.py --run $run --lot $lots --from extract_documents --through merge_integrations
.\.venv\Scripts\python.exe src/scripts/review.py prepare --run $run --lot $lots --out "runs/review-blocco1-rapidocr.zip"
```

No scan, new AI request or delivery is involved in the first pipeline command.
The explicit scope excludes the census-only folder, whose configuration is not
an operational lot. Ragusa/2026 had no Scan index at the 19 December 2026
baseline: scan it separately and add it to the scope when available. Before
starting, make sure no previous parser run is still
active. A pending attempt with phase `running` can be retried by a full Parse
Documents; a pending `ready` attempt requires explicit publication recovery.
Check that every selected lot has a usable Scan input and that the pipeline
completed successfully before preparing its review package.
Use the normal task executor to resume extraction. Compatible previously
completed native/OCR/blank artifacts are retained; new work uses the configured
OCR. To apply RapidOCR retroactively, explicitly select documents/pages using
the refresh settings in [task execution](task_execution.md#compatibility-policy-m05).
Unverifiable historical checkpoints may require re-extraction.
Do not delete `integration/`, accepted observations or generation directories.
Review the Effective merge report for historical conflicts before submitting the
new AI package. `review.py generate --run $run --lot $lots` is the alternative distributed
review workflow (default observations.v2), not an additional required step.
Use `review.py status --run $run --lot $lots --json` for per-batch status; the ordinary
status output is now a concise aggregate. For a new Colab source use `receive`
to append observations to immutable history rather than replace the direct AI input.

For optional CUDA inference select `ocr.gpu: true` only in an environment with
a compatible ONNX Runtime GPU installation and CUDA provider; keep it `false`
for normal CPU operation. The engine is local, with bounded inference and
configurable Tesseract fallback (`ocr.fallback`).

The direct `review.py apply` input retains its single-source contract: a
subsequent reading with identical provenance may add disjoint pages, but
cannot remove previously accepted observations. A changed AI source must be
kept separate (the existing Workspace sources support independent readings).
This prevents automatic replacement of accepted readings by a partial review.

## Migration baseline (19 December 2026)

The read-only diagnostic at `runs/Blocco 1/diagnostics/summary-20261219T080510140785Z.json`
records 33,490 pages and 767,379 READY punches in 11 published Parsed lots;
11,743 pages have the documentary label UNRECOGNIZED. Bologna, La Spezia
and Mantova have pending parser attempts (`running`); the two Ragusa lots
had no Parsed publication. Counts are not an end-to-end migration result.
Keep the referenced generations for comparison with `diagnose.py --baseline`.
The local PP-OCRv5 worker also passed a real synthetic two-clock inference
with fallback disabled. No operational OCR, merge or delivery was run.
