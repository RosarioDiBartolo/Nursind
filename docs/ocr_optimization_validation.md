# OCR optimization validation — 2026-12-19

## Scope and reproducibility

This pilot validates the implementation through M5, not a production-quality
release gate. No operational extraction, checkpoint, Parsed, Effective, or AI
integration was rewritten. The benchmark used separate `.tmp` storage and the
same production extraction worker as the benchmark CLI. No sensitive source
content or temporary experiment artifacts are committed.

- M0: the regression fixture selects physical pages 2 and 19 of a 20-page PDF;
  only these pages are extracted. Document scope instead extracts all 20 pages.
  The full document remains available as frozen context for the ordinary parser;
  OCR-only experiments do not run it. Do not compare old whole-PDF timings to
  selected-page timings (the comparison report flags incompatible scopes).
- M0.5/M1: artifact contract compatibility, document and page checkpoint reuse,
  explicit selective re-extraction, provenance, optional profile sidecars,
  phase timings and persistent OCR subprocesses are covered by regression tests.
- M2/M3: deterministic fixtures exercise the adaptive paths, including mixed
  orientations, direct full OCR versus legacy preview + full, fallback on
  insufficient evidence, ink-triggered regional retries, and equivalent crop
  reuse. Legacy remains the default.
- M4/M5: real RapidOCR CPU inference on four synthetic scanned pages, four
  planted clock candidates per page (16 occurrences). Each raster is RGB
  720x350 with white background and black Arial 25 pt text, title `MARZO 2024`,
  two day rows containing `08:00`, `14:12`, `07:30`, `13:15`; each PDF page
  measures 172.8 x 84 points. All experiments use the same frozen PDF and
  independently constructed clock labels, `batch_size=1`, parallel threshold 1,
  `inter_op_threads=1`, `png_compression=6`, and no Tesseract fallback.

For reproducible CLI parameters and isolated storage see [benchmark.md](benchmark.md).
The host has 8 logical CPUs; a production run and regression tests were also
active. The measured host load is high. A single repetition per configuration,
only four easy pages, and cold-start cost make these exploratory measurements.

## M4 — Hardware matrix (fixed selected pages)

A–G: automatic orientation, deskew, preprocessing and table-region recovery
were disabled equally for all configurations. This isolates hardware and DPI
without claiming that these flags are appropriate for real scans.

| Variant | Workers | Intra threads | DPI | Wall s | Extract s | Pages/min (extract) | Page p50 s | p95/p99 s | Cold starts | Host CPU % | Peak tree RSS MiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| A | 1 | 1 | 300 | 36.49 | 36.45 | 6.58 | 3.62 | 17.04 | 1 | 80 | 625 |
| B | 2 | 1 | 300 | 30.19 | 30.13 | 7.97 | 11.07 | 17.75 | 2 | 100 | 1080 |
| C | 4 | 1 | 300 | 35.66 | 35.63 | 6.74 | 24.51 | 24.70 | 4 | 100 | 1619 |
| D | 2 | 2 | 300 | 27.51 | 27.46 | 8.74 | 9.41 | 15.91 | 2 | 100 | 1048 |
| E | 4 | 2 | 300 | 31.56 | 31.53 | 7.61 | 21.39 | 22.16 | 4 | 100 | 1610 |
| F | 2 | 2 | 250 | 26.98 | 26.95 | 8.91 | 9.44 | 15.85 | 2 | 100 | 1045 |
| G | 2 | 2 | 200 | 30.61 | 30.41 | 7.89 | 9.69 | 16.92 | 2 | 100 | 1048 |

Every variant completed 4/4 pages, 4 OCR calls, 16 correct, 0 missing and
0 false-positive clocks (precision/recall 1.0; each of pages 1–4 had
4/4 correct clocks, no misses or extras). No semantic event accuracy is claimed.
D reduced extraction wall time by 24.7% relative to A (1.33x throughput).
F is marginally faster than D under these conditions, but lowering resolution
is not justified by this easy sample. Extra workers consumed substantially more
memory without improving throughput relative to D. Page latency includes cold
worker startup; percentiles on four pages are not estimates of production tail
latency.

## M5 — Functional ablation (fixed hardware, full OCR options)

Same four frozen pages, 2 workers, 2 intra threads, 300 DPI, automatic
orientation, deskew, preprocessing and table-region recovery enabled.
V2 uses both legacy strategies; V3 changes only orientation; V4 changes only
regional recovery relative to V3.

| Variant | Orientation | Regions | Wall s | Extract s | Pages/min (extract) | p50 s | p95/p99 s | OCR calls | CPU % | Peak RSS MiB |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| V2 | legacy | legacy | 25.76 | 25.73 | 9.33 | 8.84 | 14.51 | 4 | 99 | 1018 |
| V3 | adaptive | legacy | 25.77 | 25.73 | 9.33 | 9.07 | 14.78 | 4 | 99 | 1125 |
| V4 | adaptive | adaptive | 25.15 | 25.13 | 9.55 | 8.75 | 14.64 | 4 | 91 | 1057 |

All variants completed 4/4 pages, two cold model starts, and the same 16/16
independent clocks. Each page had 4 correct, 0 missing, 0 false positives.
The V2→V3 and V3→V4 comparison receipts reported four unchanged labelled
pages. No material speedup is demonstrated by the adaptive strategies on
this already-upright, easy scan: every page needed one OCR call in all variants.
The targeted regression fixtures demonstrate the algorithmic reduction in
redundant calls where their preconditions hold, not the prevalence of those
cases in production.

## M5 — Real frozen-page smoke comparison

A one-page subset of the existing `test-ocr-v2` was frozen into temporary
benchmark storage, choosing the `COMPLETE` OCR case with the fewest frozen
words (207). The PDF has six pages, but exactly one was extracted; the five
remaining layout pages were reused as frozen context. No independent clock or
event labels were available. Hardware budget: one worker (one page), two
intra-op threads, 300 DPI, inter-op 1, all full OCR options enabled, fallback
engine disabled, and timeout 90 s per OCR call.

| Strategy | Wall s | Extract s | Page latency s | Calls | Clock candidates | Host CPU % | Peak tree RSS MiB |
|---|---:|---:|---:|---:|---:|---:|---:|
| legacy / legacy | 138.13 | 138.10 | 130.27 | 8 | 82 | 95.6 | 1480 |
| adaptive / adaptive | 138.91 | 138.87 | 130.79 | 8 | 82 | 96.0 | 1480 |

Both completed successfully with one cold model, seven warm calls, two
orientation previews, one orientation full pass and five regional calls;
no failed calls, timeouts, regional cache hits or skipped groups. The exact
clock multiset was unchanged: 82 shared occurrences, 0 legacy-only and 0
adaptive-only. The comparison correctly has 1/1 matched cases and 0 labelled
cases, so neither precision nor recall is established. No speed gain occurred
on this page; the conservative policies preserved the legacy path. This
confirms real-file execution and scope isolation, not the general performance
or quality of either strategy. The entire 50-page dataset was deliberately not
re-extracted while the operational run was active.

## Release decision

Retain 300 DPI and legacy orientation/region defaults. The 2-worker/2-thread
CPU configuration is a promising **candidate**, not a universal optimum.
Estimate production quality and speed using a stratified, independently
labelled subset with hard layouts, rotations, dirty tables, empty/non-attendance
pages and repeated clocks; evaluate each page and the worst layouts before
promoting adaptive strategies. Existing `test-ocr-v2` contains 50 selected
pages across 37 documents but its independent clock and event labels are null.
Without those labels, differences cannot establish a precision/recall gain or
regression. Never replace historical production artifacts for this experiment.

## Regression validation

The combined suite (`test_benchmark`, `test_benchmark_scope`,
`test_document_ocr`, `test_ocr_adaptive`, `test_document_tasks`,
`test_extraction_resume_compatibility`, `test_task_graph`) passed 82 tests.
Two additional targeted regressions passed: comparison quality aggregation and
unequal timing scope, and Windows-spawn compatibility. The latter verifies that
positional pickle state from the original 18 OCR fields and transitional M4/M2/M3 layouts correctly
loads into the current 22-field class. New fields are appended, not inserted.
This guards workers spawned by a still-running Windows coordinator after an
in-place code update. This was simulated, not tested by interrupting the
user's ongoing job.
