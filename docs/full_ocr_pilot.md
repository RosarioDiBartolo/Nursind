# Astra — paired full-page OCR pilot (phase 5)

This isolated trial asks whether re-reading an entire page with the current
local OCR provides additional evidence beyond replaying the current parser on
the frozen OCR. It is not a production re-extraction, admission, or coverage
certificate.

## Preregistered scope

The sample is selected once from the 299 independent random READY source
clusters in the frozen Astra acceptance manifest: fixed 8 per block, favoring
distinct lots and then a predeclared SHA rank. PDF digest, document key and
source alias are disjoint. The exposed Pisa orientation benchmark PDF is
explicitly excluded by its SHA. No detector, parser, event, or gold predictions
are examined to select the sample. This intentionally balances blocks/lots and
does not estimate uniform page-level prevalence.

The sample may subsequently be stratified by screen-negative status only after
the full visual journal is complete and page/layout/revision binding verified;
absence of a visual candidate or unbound frame is not negative evidence. This
is a descriptive subgroup, not validation or resampling.

Run from repository root with the local virtual environment:

```powershell
$source=(Get-Content 'runs/diagnostics/pisa-orientation-20261227/report.json' -Raw | ConvertFrom-Json).identity.source_sha
.venv\Scripts\python.exe src/scripts/full_ocr_pilot.py --out runs/diagnostics/full-ocr-pilot-rev3505 prepare --manifest runs/diagnostics/astra-coverage-acceptance-20261227/freeze-v2/manifest.json --exclude-source $source
.venv\Scripts\python.exe src/scripts/full_ocr_pilot.py --out runs/diagnostics/full-ocr-pilot-rev3505 run
```

Preparation performs **zero OCR**: verifies the freeze seal, exact Workspace
revision/page/document payload, original PDF SHA, canonical frozen layout,
historical raw artifact, same active integration sources, Effective snapshot,
current parser/composition, OCR dependencies/code, lot OCR settings, and cached
local model fingerprints. A missing input produces HOLD without replacement of
the preregistered case. The plan is never silently overwritten.

Execution forces the existing local RapidOCR engine, single CPU inference
thread, no fallback, using each lot's existing DPI/orientation/region settings.
The selected source page alone is fully re-read; any normal regional attempts
are part of the production OCR engine and recorded in its profile. Both arms
parse the entire document to retain context, using all other frozen layouts
unchanged. The paired parser run and exact source overlay set are identical.
If document full_text cannot be uniquely replaced for the selected page, both
arms use layout-derived full_text and the receipt flags this departure from the
exact global parser replay baseline. This is not a complete all-pages-in-
document OCR experiment.

The raw parser and simulated Effective comparisons preserve occurrence
multiplicity. Per receipt there are additions, removals, same-ID semantic
changes, any other-page spillover, frozen/current layout identities, profile and
input hashes, unchanged source-set identity, existing protected AI/manual IDs
missing or changed in each arm, and per-arm event lists for independent gold
adjudication. Nothing is written to the canonical DB or artifacts. A simulated
Effective loss is a blocker for future admission, not a change to an actual
review. No result may be counted as a real recovery without independent gold.

## Progress, outputs and resume

Default stdout is one bounded summary; INFO progress and 15-second heartbeats
(including waiting during an actual OCR) go to stderr. Pass `--json` before the
subcommand for structured stdout, or `--verbose` for debugging. Use `run --max-new N`
to bound a batch; rerun the identical command to resume. Exit 0 means all 16
cases compared successfully, nonzero means partial/HOLD or failure. Inspect:

- `plan.json`: immutable preregistration, exact input and producer fingerprint.
- `layouts/<sample-id>.json`: immutable fresh layout/profile receipt, persisted
  before any parser comparison; reuses only the exact sealed plan binding.
- `receipts/<sample-id>.json`: per-case paired simulation or explicit HOLD.
- `summary.json`: counts/deltas/status; independent adjudication pending.

Do not run two processes on the same output. A changed Workspace, source,
layout or producer requires investigation and a fresh isolated output/plan.
Never repeat OCR to resolve a parser-only failure if the exact fresh layout
receipt already exists. Review the independently annotated gold, compare
frozen vs fresh on the same page, and report unknown and physically unreadable
separately before deciding whether targeted or broader full OCR is justified.

## Cached comparison correction (v2)

The original v1 consumer expected the engine string `rapidocr`; the
production local engine emits the concrete model provenance
`PP-OCRv5-mobile-latin`. An actual run may therefore finish OCR successfully
but produce paired-parse HOLD receipts. Do not retry OCR or replace these
original receipts. The versioned comparison-only consumer checks the original
plan, original producer/engine/CPU/model seal, exact original receipt/profile,
input/overlay binding and original HOLD. It passes the exact original
model-bearing layout and metadata to the parser, records one new sealed
comparison per original layout/HOLD receipt, without new OCR.

```powershell
.venv\Scripts\python.exe src/scripts/compare_cached_ocr_pilot.py --pilot runs/diagnostics/full-ocr-pilot-rev3505 --out runs/diagnostics/full-ocr-pilot-rev3505-cached-v2
```

The output must be distinct from the original pilot. Versioned
`summaries/*.json` and immutable `receipts/*.json` preserve comparison lineage;
repeat the same command to reuse exact completed comparisons. The original
producer remains unmodified and must still match. No new OCR, admission, or
canonical writes. Independently adjudicate the new comparison event lists
against the blinded gold rather than the original HOLD comparisons.
