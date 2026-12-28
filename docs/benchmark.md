# Component benchmarks (local, isolated)

Use `src/scripts/benchmark.py` to test production extraction and parsing on a
repeatable sample, rather than reprocess an operational run. All output lives
under the ignored `benchmarks/` directory. Do not copy datasets or reports to
Git or external systems: they may contain personnel data.

## 1. Freeze a sample

```powershell
python src/scripts/benchmark.py sample --run "runs/Blocco 1" "runs/Blocco 2-input" --pages 150 --strategy stratified --seed 42 --name general-v1
python src/scripts/benchmark.py sample --run "runs/Blocco 1" --lot Grosseto --pages 10 --strategy targeted --state UNRECOGNIZED REVIEW_REQUIRED --pdf --name grosseto-ocr
```

Sampling reads published Parsed pages and matches them to current Documents
manifests, without touching either. Their published labels are selection
metadata, not a claim that the current extraction or parser produces the same
result. `random` draws a seeded sample; `stratified` round-robins strata by
run/lot, published state, parser and page kind; `targeted` requires an explicit
`--state`, `--parser`, `--kind`, `--gap-type` (open/conflicting) or `--method`
(native `normal`/`vertical`, `ocr`, `blank`) filter. The method filter reads
extraction page metadata once per eligible document and can be slower. Other
filters are applied before reading that metadata; the progress log distinguishes
the catalog and document-metadata phases. Census/mapping-only folders are skipped,
while operational lots missing a Parsed publication remain errors. Use `--documents N` to sample complete
documents rather than individual evaluation pages. `--lot` scopes exact
relative lot names across the specified runs. Missing or invalid publications
are explicitly reported; the requested size must fit the eligible population.

Even page samples freeze the **whole** extraction JSON so the actual parser
retains document context. Only the chosen physical pages are evaluated.
`--pdf` additionally freezes exact original PDF bytes, verified by the recorded
source SHA-256; by default it uses local files/caches only. Add
`--allow-download` to permit acquiring missing originals from Drive. For example:

```powershell
python src/scripts/benchmark.py sample --run "runs/Blocco 1" --pages 50 --method ocr --pdf --allow-download --name test-ocr-v2
```

Missing local PDFs, mismatched hashes, Drive authentication/download errors and
archive errors have distinct diagnostic codes. Repeated failures are aggregated
in the progress log, with per-document reasons in `manifest.json`. A failed
freeze discards its unreferenced layout copy and is not silently replaced with a different case. An incomplete
sample is marked partial; use a different dataset name to create another sample.

## 2. Run experiments

```powershell
python src/scripts/benchmark.py run --dataset general-v1 --component parser --name baseline
# Change the parser implementation, then run against the exact same inputs.
python src/scripts/benchmark.py run --dataset general-v1 --component parser --name candidate

python src/scripts/benchmark.py run --dataset grosseto-ocr --component end-to-end --engine tesseract --no-preprocessing --name tesseract
python src/scripts/benchmark.py run --dataset grosseto-ocr --component end-to-end --engine rapidocr --name rapid-adaptive
```

The three components are `parser` (frozen Extract Documents JSON, ordinary
parser service plus canonical semantic publication), `ocr` (production native
and OCR extraction service, no parser), and `end-to-end` (PDF through semantic
Parsed). Native extraction remains preferred; the OCR component is not a
forced OCR of every native page. `--no-preprocessing` switches off orientation,
deskew, cleaning and regional recovery. To change individual settings, pass
`--ocr-config settings.json` containing an `OcrOptions` object. OCR is enabled
and Tesseract fallback disabled by default for meaningful comparisons. Explicit
options override that default. The score thresholds are fixed to the standard
0.72/0.08 preset. A page-sampled PDF experiment extracts **only** the selected
physical pages, grouping consecutive pages without bridging gaps. Document
samples extract the entire source PDF. The original source identity and page
numbers are preserved. In a page experiment, unselected pages retain their
frozen layouts and page metadata; selected failures never fall back to the old
reading. For document-level context, the production parser reads the complete
mixed layout in both parser and end-to-end experiments; only selected cases are
evaluated. OCR-only experiments do not invoke the parser, and parser-only
experiments do no PDF I/O. Mixed document text is reconstructed from layout
lines for frozen pages, since their original per-page native text is not stored;
document-level native/vertical quality scores are unavailable, not fabricated.

Reports distinguish documents and pages selected, pages planned/extracted,
frozen context pages, parser pages, completed/failed cases, planned/completed
ranges, OCR calls and pre-existing context errors. The progress bar for the
extraction pool measures completed ranges. Do not compare the wall times of
legacy whole-PDF page-sample experiments with new selective experiments as an
OCR speedup: comparison reports mark incompatible execution scopes.

Every PDF experiment captures `ocr_profiles` (document ID, physical page,
worker, sequential call, purpose, submitted raster size/DPI, orientation,
region and outcome) and `ocr_profile` (aggregate latency and work counts).
The latter reports mean/P50/P95/P99/min/max/total in milliseconds, counts by
purpose and engine, timeouts, cold/warm model loads, phase distributions,
OCR pages per wall second and the twenty slowest pages. It also retains the
earlier seconds-based fields. RapidOCR detection/recognition timings come
from the engine when provided; classification is disabled and unavailable
measurements are not represented as zero. Response wait includes inference,
and nested phases overlap: do not sum them to estimate wall time. CPU/RSS
figures are sampled for the process tree, not exact peaks. No recognized text
is duplicated into the timing records.

The tool records Git commit/dirty status, parser code fingerprint, extraction
signature, configuration, per-document stage timings and per-case results.
Experiment names are write-once. Run the baseline before changing code, or run
it from the appropriate version of the repository against the frozen dataset.
The parser uses its normal calendar and configuration; its version fingerprint
includes the calendar year. Nothing syncs Workspace or invokes Merge, AI or
delivery. Artifacts of each experiment are isolated under its own directory.

For hardware tuning, keep the dataset and recognition strategy fixed. The
production and benchmark options share `dpi`, `threads` (ONNX intra-op),
`inter_op_threads` (ONNX inter-op, requested setting), `timeout_seconds` and
`png_compression` (lossless transport; default 6). RapidOCR uses one persistent
OCR subprocess per extraction worker; its model is initialized once per
worker/configuration, except after a timeout or transport failure. Use a small
OCR sample and `--page-batch-size 1 --page-parallel-threshold 1` for the worker
matrix, keeping those settings fixed across runs. For example:

```powershell
python src/scripts/benchmark.py run --dataset pilot --component ocr --name A --workers 1 --threads 1 --dpi 300 --page-batch-size 1 --page-parallel-threshold 1
python src/scripts/benchmark.py run --dataset pilot --component ocr --name B --workers 2 --threads 1 --dpi 300 --page-batch-size 1 --page-parallel-threshold 1
```

Repeat for `(workers, threads) = (4,1), (2,2), (4,2)`, then vary DPI to 250
and 200 using the best measured configuration. Use the same frozen sample for
all comparisons; do not infer performance from worker count alone. With
concurrent operational runs, resource and timing measurements are not controlled.

Orientation strategy is separately configurable with `--orientation-strategy
legacy|adaptive` (or `ocr.orientation_strategy` in pipeline/experiment JSON).
The legacy preview-then-full path remains the default. Adaptive mode detects
sideways rasters, ranks 90/270 from asymmetric printed ink, and tries a single
full pass only when that hint is strong. The full reading must still satisfy
the existing attendance-structure test and confidence threshold; ambiguous
results return to the legacy previews, reusing an already read full raster.
The per-page profile records the hint, candidate order, direct acceptance and
fallback. PDF rotation is already reflected in the raster; neighbouring
readings are deliberately not hard constraints or scheduling-dependent inputs.

Regional recovery can be compared separately with `--region-strategy
legacy|adaptive` (or `ocr.region_strategy`). Adaptive recovery uses confidence
of observed header labels, incomplete/low-confidence clock slots and actual
cell ink. Only confidently white unfilled cells are skipped; incomplete row
anchors retain the original bounded fallback. A movement strip is skipped only
if its observed anchors are high confidence and no unaccounted ink remains.
Exact, equivalent successful regional calls are reused within the same page
(PSM and whitelist are part of Tesseract's identity, not RapidOCR's). Conflicting
or low-confidence observations retain the existing reconciliation and evidence.
The legacy strategy remains the default until independent real-page validation.

## 3. Reference and comparison

`datasets/<name>/reference.json` starts with **null** labels. Fill them using
independent, verified inspection of the original pages, not the parser baseline.
For example:

```json
{
  "events": [
    {"timestamp": "2020-11-12 07:30", "direction": "E"},
    {"timestamp": "2020-11-12 14:00", "direction": "U"}
  ],
  "clocks": ["07:30", "14:00"]
}
```

This is the value of one case under `labels`, keyed by its stable case ID.
`events` describes the complete correct date/time/direction multiset; `clocks`
describes **all raw printed clock candidates** that the OCR metric should
recognize, including non-punch clocks. `null` means unlabelled, whereas `[]`
means independently verified empty. Partial labels must remain null until
complete. Duplicate occurrences count independently. No accuracy is inferred
from an unlabelled case or from a failed OCR/parser run.

```powershell
python src/scripts/benchmark.py compare --dataset general-v1 --baseline baseline --candidate candidate
python src/scripts/benchmark.py compare --dataset grosseto-ocr --baseline tesseract --candidate rapid-adaptive --json
```

Compare only experiments of the same component and frozen dataset. The report
shows matched pages, unavailable cases, event/clock additions and removals,
functional states and gap counts (for parser results), and timings. Precision,
recall, correct, missing and false positive counts use only the common successful
labelled cases. Regressions and improvements require independent labels;
unlabelled changes remain differences. The reference hash pins the exact labels
used by the report. Raw OCR clock accuracy is not semantic punch accuracy.
The comparison also attributes date/time/direction errors only when unmatched
events have a unique two-way, one-field match; ambiguous events remain
unclassified missing/false positives. Reports aggregate residual gaps, pages
without events, documents without events **in the selected pages**, and verdicts
by layout kind and parser. No labels means no correctness verdict or attributed
event error. Changed metric contracts publish distinct comparison receipts,
leaving historical results intact.

All three commands emit compact stdout by default (`--json` for full command
result), INFO progress with heartbeat on stderr and a path to the detailed
receipt. Exit codes: 0 success, 2 partial, 1 failure. Use the same `--root`
before the subcommand to choose isolated storage elsewhere. The previous
`benchmark_ocr.py` supports imported hash-bound crop datasets; the new CLI is
the canonical workflow for sampling Nursind runs and running whole components.

See [the M5 validation report](ocr_optimization_validation.md) for measured
results, quality limitations, and the current release recommendation.

Deferred: Merge and other component adapters, Explorer comparison views,
production block migration and new independently validated real-page labels.

## One-page orientation diagnostic (D1)

Use a local manifest next to a frozen PDF under ignored benchmark storage.
Example with synthetic values (replace the digest with the exact PDF SHA-256):

```json
{
  "pdf": "sample.pdf",
  "sha256": "<64 hex characters>",
  "page": 1,
  "ocr": {"dpi": 300, "threads": 2, "preprocess": true},
  "grid": {
    "rotation_ccw": 270,
    "first_y": 80, "row_step": 12, "entry_x": 100, "exit_x": 145,
    "rows": [["08:00", "14:00"], [null, null], ["20:00", "24:00"]]
  }
}
```

```powershell
.\.venv\Scripts\python.exe src/scripts/benchmark.py orientation --manifest benchmarks/sample.json --name before
```

Only the one-based target page is rendered. The seven readings are native
(normal/vertical selection), legacy, adaptive and forced 0/90/180/270 degrees
counterclockwise relative to the already rendered PDF. All OCR runs use the
same settings with fallback disabled to avoid mixing engines. The automatic
readings exercise OCR even if native text would be retained. Inspect the
native method, quality and OCR reason to distinguish that case. No Drive,
checkpoint, parser, AI or delivery writes. Use a fresh name per run.
Repeat with `--automatic-only` for the two automatic strategies after a change.

`benchmarks/orientation/<name>/summary.json` includes the input digest,
page, timings, inference profiles and decision evidence, ordered days, rows,
clock counts, confidence, layout fingerprint, dimensions and out-of-bounds
boxes. Success means all requested readings ran without optional errors.
Check the measurements separately. Exit codes 0/2/1 mean success/partial/failure.
Default and verbose stdout contain only the summary. Use `--json` for full output.

Both references are optional. For a manually labelled entry/exit pair of
columns, use upright PDF points for the centres of cells in `grid`. Include
empty rows to preserve spacing. Only unique readings within 48% of each
pitch are credited. Wrong orientation misses every expected cell. These are
printed slots, not validated dated events. For explicit E/U marks on dated
rows use `"explicit_events": ["01 E08:00", "01 U14:00"]` instead. Absent
references produce null scores. Do not commit PDFs, local manifests or reports.

## Comparing OCR engines on scanned attendance sheets

Verify eligibility against the original PDF before sampling. Count non-whitespace
characters on each physical page, and record whether the page actually paints an
image. Keep pages with neither text nor an image as a separate count. Deduplicate
by source digest and physical page. A Workspace state such as `READY` is useful
for stratification. The reference transcription must come from the image.

- On annotated clock cells, count exact readings, other valid clocks, missing
  readings and execution failures. Include empty cells to measure false alarms.
- On full pages, compare the multiset of printed times with the reference.
  A match elsewhere on the page can inflate this count. Where labels include
  boxes, also check that the recognized value falls inside the expected cell.
- For pipeline acceptance, compare the date, time and direction as one event.
  Check newly introduced events and previously correct events lost on the same
  source pages before changing the production engine.

Report the hardware, actual inference provider, image dimensions, thread count
and batch size with median and p95 latency. Separate setup and transfer times.
Use disjoint documents for the difficult-page and `READY` checks. Keep the
per-case evidence, notebooks and frozen images in the ignored benchmark folder.
