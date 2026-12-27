# OpenCV before OCR — isolated five-arm test

This benchmark tests the speed/quality tradeoff of replacing or complementing
RapidOCR text detection. A region count is not a recognition or punch count.
No operational extraction, parsing, review, publication or paid AI service is invoked.

## Locked scope and arms

The 16 source-disjoint READY clusters are exactly the earlier preregistered
full-page OCR pilot (8 per block). All A profiles, layout and comparison
receipts are seal-checked; the original OCR and parser producer must still
match. The four preflight cases are the first two preregistered cases per
block. Neither cohort is selected using labels, current parser output or
omission boxes. The detector thresholds and recovery budgets are fixed before
running these cases; do not tune against the final gold labels.

- **A:** original full-page production RapidOCR detector+recognizer, including
  its orientation, preprocessing and regional recovery profile, reused from
  sealed receipts and cached full-document parser/composition comparison.
- **B:** image-only OpenCV rule suppression, shallow horizontal grouping and
  text-like components, including small date candidates. Each same-original-
  pixel crop, padded only for recognition, is recognized with an individual
  local PP-OCRv5 recognizer call, no detector.
- **C:** same B crops, same local model; pass the image list to the actual
  RapidOCR recognizer batch API. Record actual ONNX tensor shapes and batch
  sizes at `infer_argmax`, not an inferred batch count.
- **D:** C plus at most 16 local full-detector/recognizer calls on uncertain or
  empty crop regions. Preserve confident original words. Do not mix unrelated
  fragments or infer an event.
- **E:** D plus at most 10 additional image-only unexplained glyph or bounded
  missing-date-lane regions (maximum four date regions); a geometric expected
  row proposes a crop only, never fabricates a day or clock. Confidence is not
  independent correctness evidence, and unmatched regions outside budget stay unresolved.

All B–E use the A-attested DPI and orientation and exact same deskew algorithm;
this tests detection conditional on known upright orientation, not a new
orientation detector. A full historical elapsed time is subject to different
CPU contention and contains retries absent in the other arms. As a secondary
matched timing test, the four locked preflight cases also run one direct
RapidOCR detector+recognizer call on the prepared raster. That time excludes
production orientation/recovery and is only compared with B–E's corresponding
detection/recognition time, not used as new A quality baseline.

B–E each run the same current full-document parser with exactly one new layout,
all other frozen layouts retained, and recomposition with the same original
AI/manual source set, entirely in memory. Report raw events and Effective
separately, missing/changed protected identities, recognized date-day and
word geometry, not hypothetical admissions.

## Run

From repository root, using the existing local venv:

```powershell
.venv\Scripts\python.exe src/scripts/opencv_ocr_benchmark.py --pilot runs/diagnostics/full-ocr-pilot-rev3505 --cached runs/diagnostics/full-ocr-pilot-rev3505-cached-v2 --out runs/diagnostics/opencv-before-ocr-v1-rev3505 prepare
.venv\Scripts\python.exe src/scripts/opencv_ocr_benchmark.py --pilot runs/diagnostics/full-ocr-pilot-rev3505 --cached runs/diagnostics/full-ocr-pilot-rev3505-cached-v2 --out runs/diagnostics/opencv-before-ocr-v1-rev3505 run --max-pages 4
.venv\Scripts\python.exe src/scripts/opencv_ocr_benchmark.py --pilot runs/diagnostics/full-ocr-pilot-rev3505 --cached runs/diagnostics/full-ocr-pilot-rev3505-cached-v2 --out runs/diagnostics/opencv-before-ocr-v1-rev3505 run
```

Preparation performs no OCR. Each recognition stage and completed page gets
an immutable seal/checkpoint across interrupted runs; use the same path and
command to resume, no second simultaneous process. Preflight intentionally
produces PARTIAL status until the complete sample exists. Standard output is
one short summary, INFO heartbeats on stderr; `--json` and `--verbose` are global
flags before the subcommand. A held arm remains held in the receipt, never
counted as a successful comparison. Runtime uses one local CPU ONNX worker,
with no GPU or network fallback and the exact installed model. CPU process
time, working-set memory, actual batch shapes, area, calls, stage times and
separate parser times are recorded.

Only once all 16 prediction receipts and their full summary are sealed,
evaluate independently annotated gold. The evaluator refuses partial
prediction scope before opening gold:

```powershell
.venv\Scripts\python.exe src/scripts/evaluate_opencv_ocr.py --benchmark runs/diagnostics/opencv-before-ocr-v1-rev3505 --gold runs/diagnostics/astra-coverage-acceptance-20261227/freeze-v2/visual-gold-adjudicated-consensus-v2.json --out runs/diagnostics/opencv-before-ocr-v1-rev3505/evaluation.json
```

Compare true event multiplicity (date/time/direction), confirmed extras only
on complete visual references, known readable recall, true event losses vs A,
and parsed/Effective differences. For gold positions with valid source frame,
report one-to-one strict IoU matches of OCR word boxes and raw OpenCV regions;
missing/ambiguous boxes and unknown labels are not negative evidence. Physical
word-box localization is not proof of correct OCR content. The small READY
source-cluster cohort is a speed/quality development result, not a statistical
production certification or authorization to change extraction.

## Actual v1 outcome (revision 3505)

All 16 source-disjoint cases and 80 paired arm simulations completed. The
independent reference adjudicated all 16 pages as complete-readable, with 591
true punches. Frozen OCR + updated parser represented 591/591 (and eight
explicitly verified midnight markers). Fresh production A instead represented
578/591, with 13 true misses and no confirmed false extras.

| Arm | True represented | Misses | Confirmed extras | Recall | Median OCR wall s |
|---|---:|---:|---:|---:|---:|
| A | 578 | 13 | 0 | 97.80% | 66.20 (historical full) |
| B | 199 | 392 | 4 | 33.67% | 52.29 |
| C | 199 | 392 | 4 | 33.67% | 64.05 |
| D | 201 | 390 | 4 | 34.01% | 82.20 |
| E | 201 | 390 | 4 | 34.01% | 96.97 |

Raw parser and simulated Effective results coincide on this cohort. None of B–E
adds a true occurrence absent from A; B/C lose 379 A-represented occurrences,
D/E lose 377. No protected AI/manual IDs are missing or changed. The damage
occurs in both blocks. B and C event multisets are identical on all 16.

All 591 source-rendered gold event boxes are distinct and available. Strict
one-to-one IoU>=0.5 word-box hits: A 491, B–E 446. OpenCV raw region hits:
437. The 13 A-specific misses have exact physical positions: A's OCR word
boxes overlap 10/13, OpenCV raw and recognized regions 6/13. This overlap
implies a representation/interpretation investigation is needed, not that
the OCR text is correct. It distinguishes missing semantic occurrences from
potential missing physical detections.

OpenCV produced 12,460 regions in 5.86 seconds on 16 pages. B actual single
crop inference 12,460 tensors / 784.09 recognizer seconds; C actual list-input
16 API calls and 2,084 tensors / 984.75 recognizer seconds, about 25.6% slower
on this CPU despite verified batch sizes up to six. D/E added 256/416 local
detector calls in total, accepted 10/14 words and represented only two extra
correct punches relative to C (none relative to A). Recognized punch-days
A 276/310; B/C 182/310; D/E 183/310. Matched four-page direct detector timings
median: A 35.57s; B 38.71s; C 50.43s; D 63.37s; E 80.96s. These are the
conditional same-prepared-raster comparisons; historical full A wall times
contain extra stages/variable prior CPU contention and are not an equivalent
speed comparison. Peak process working set measured in the new arms ~1.45GB.

The main failure is fragmented text rather than image segmentation speed:
individual glyphs/noise create false prefixes, split compact E/U clocks, and
break row lines, even at very high reported recognition confidence. A count of
555 versus 429 tokens on a development-inspected page corresponded to 16
versus 31 printed day headers, and no versus 49 parsed punches.

**Decision:** do not replace RapidOCR detection or trigger blanket OCR.
Use OpenCV region geometry as independent gap evidence; keep the prior OCR
and accepted integrations. Examine A's 13 exact omissions (ten have word
overlap and require token/parser/anchor investigation; three require spatial
investigation). Develop text-run/row/cell grouping that keeps complete date
prefixes, direction and clock together and excludes isolated table noise.
Then trial a distinct hybrid seeded from trustworthy existing OCR, with
recognition on exact unsupported regions, bounded detector fallback and no
wholesale replacement. Use a new document-disjoint holdout, positive physical
evidence, no true losses, nondecreasing precision/recall, measured throughput
and source protections as admission gates.

Detailed local sealed receipts and evaluation:
`runs/diagnostics/opencv-before-ocr-v1-rev3505/evaluation.json` and
`evaluation-a-omissions.json` (aggregate results only in this document).
These development results do not authorize any production change.
