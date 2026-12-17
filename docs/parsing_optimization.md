# Parsing optimization — baseline A1

Branch: `feature/parsing-optimization`. Base: `0b8966ff6f565ed6166a38eb4a0a1c86a9535813`.
Main remains the operational branch. Read existing artifacts without publishing
anything. The experiment output must be outside the input run and artifacts.

## A1 — independent baseline (implemented; local verification pending)

From the original Nursind checkout (PowerShell):

    git fetch origin
    git worktree add -b feature/parsing-optimization ../Nursind-Parsing origin/feature/parsing-optimization
    Set-Location ../Nursind-Parsing
    $python = "..\Nursind\.venv\Scripts\python.exe"
    & $python -m pytest -q tests/test_parsing_baseline.py
    & $python src/scripts/parsing_baseline.py --run "../Nursind/runs/Blocco 2-input" --lot BENEVENTO CATANZARO --out "runs/benchmarks/baseline-pilot.json" --json

Omit --lot to cover the block. Use a new --out path for each execution.
The original checkout's environment is reused; the script bootstrap imports
the worktree code. No OCR, parsing, merge, AI API or delivery is triggered.

The comparison uses canonical active Parsed events and only direct AI review
observations read from Effective, not Effective events or accepted merge
decisions. Both manifests must be aligned; page source digests must match.
Distinct document-date/time/direction keys are compared within each page,
including 24:00. Duplicate observations are counted separately as occurrences.
A date may be taken from the observation or a unique independently observed
period with no contradictory month. No merge or parser-derived dates and no
inferred directions enter the denominator. Partial reviews contribute positive
evidence but cannot establish absence. Parser-only events on comparable complete
reviews are disagreements, not certified false positives.

Page reference labels are attendance_with_events (positive observation),
attendance_without_events or non_attendance (successful zero-event review with
explicit page type), unknown otherwise. This does not distinguish physical blank
pages yet. Report includes the parser state vs reference class matrix and
potentially avoidable reviews, not the exact current delivery or review queue.
Excluded pages with positive AI events are safety-critical discrepancies.
Unknown, incomplete or unverified references are reported separately.
Existing AI references are silver labels and subject to review selection bias.
Do not generalize recall or exclusion safety to all pages.

Report contains local page references and event keys; never commit the report
or employee records. The full report includes both generation IDs and individual
page comparisons. Stdout JSON is aggregate-only.

## A2 — missing-punch signals (implemented; local verification pending)

Run the same CLI with a new output file. The report now assigns exactly one
primary diagnostic signal to every missing reference key and aggregates it by
parser state and lot. It uses the layout saved in Parsed only when its revision
matches the canonical page geometry, and the original parser candidate evidence.
The report does not reread PDFs or classify a disagreement as a confirmed OCR error.

Localized signals use a narrow AI bbox or point, with the original PDF-to-layout
rotation transform and overlap. AI geometry is unverified. These signals indicate
same-clock event date/direction disagreements, unresolved parser candidates,
recognizable clock without an output event, tokens without a recognized clock,
or a region with no overlapping tokens. Without a localizable reference, same
clock/direction on other dates or same date/time with different direction are
page-level coincidences only; another month's same day is reported separately.
Clock presence or absence uses the current lexical recognizers and is not proof
that the intended physical punch was or was not extracted. Conflicting positions
or unavailable layouts have distinct signals. Page-level coincidences must not
be counted as confirmed calendar errors. No changes to the production parser,
OCR, or review exclusions.

    git pull --ff-only
    $python = "..\Nursind\.venv\Scripts\python.exe"
    & $python -m pytest -q tests/test_parsing_baseline.py tests/test_parsing_failure_signals.py
    & $python src/scripts/parsing_baseline.py --run "../Nursind/runs/Blocco 2-input" --lot BENEVENTO CATANZARO --out "runs/benchmarks/baseline-a2.json" --json

## Next milestones (not implemented)
- A3: stratified manually verified reference set, including already-closed pages;
  keep document/lot holdouts and separate development from validation.
- B1: verified physically blank pages using raster evidence; distinguish sparse
  faint content, borders and failed extraction.
- B2: stronger non-attendance identification, including OCR pages.
- B3: valid empty attendance pages using recognized punch regions and visual
  evidence of empty cells; absence codes alone cannot justify ignoring ink.
- B4/B5: evaluate deterministic rules and optional lightweight classifiers;
  retain existing review policy until safety is measured, especially false
  exclusions of pages containing punches.
- C: improve the three existing structural parsers, multi-period and adjacent
  page evidence, normalization and geometry according to measured failures.
- D: compare semantic extraction quality and bounded region OCR variants,
  including alternative engines only if measured recovery justifies them.

No changes to production parsing or exclusion rules in A1.
