# Event Preparation

```powershell
.\.venv\Scripts\python.exe src\scripts\extract_events.py
.\.venv\Scripts\python.exe src\scripts\filter_midnight.py
.\.venv\Scripts\python.exe src\scripts\pair_events.py
```

Event extraction writes `events.csv` and `pages.csv`. Cleanup writes
`events.cleaned.csv` and the removed-row audit. Pairing writes one
`*.pairs.csv` per employee.

Implementation: `core.events.extraction`, `core.events.filtering`, and
`core.shifts.pairing`.

## Damaged monthly attendance text

For `cartellino_unico`, explicit E/U punches take priority over unlabelled
durations when no punch-column layout is available. Numbered entry and exit
headings can also identify punch columns on OCR pages. Undated candidates appear
in the extraction report under `issues[].undated_events`, with day, time, kind
and source line.

For `cartellino_unico` and `timbrature_web`, a repaired title requires at least
three distinct printed days and agreement with every parsed weekday on the page.
A printed month alone can be resolved between two dated titles exactly two months
apart if the intervening month and the printed weekdays agree.

For `situazione_mensile`, month/year recovery uses the title before the daily
table. Supported OCR substitutions in four-character year tokens and an
unambiguous month match are allowed; footer print dates are never substitutes
for missing titles. Future years and unresolved titles are rejected, not guessed
from neighboring pages. A rejected title appears as `error_missing_year_month`.

OCR time substitutions are restricted to explicitly marked E/U time tokens,
preserve character offsets, and retain the original raw text. Daily rows whose
weekday conflicts with their calendar date are excluded and reported as
`error_day_weekday_mismatch`. Pairing also refuses same-day monthly punches from
different source lines; overnight pairs across consecutive dates remain allowed.

Extraction and pairing reports use `status=warning` and populated `issues` when
pages are rejected or punches remain unmatched. Undated event pages contribute
to the coverage denominator. These warnings require review even when subsequent
enrichment/summary stages complete successfully; their status describes their
own computation, not completeness of the input documents.

Pair CSVs retain `entry_event_ref` and `exit_event_ref`, plus original source file
identity when available, for verification against canonical document JSON.

## WORKFLOW monthly attendance PDFs

`workflow_monthly` recognizes the WORKFLOW CARTELLINO MENSILE template, including
font-mapped ASCII headers and G padding in month names. It reads the six fixed
punch columns from PDF-point word positions relative to page width. Single-letter
weekday rows are supported; the output weekday is computed from the resolved date.
Missing entry/exit slots retain their column identity. Hours, schedule codes and
justification values outside the punch columns are excluded.

For this format, the month/year comes from the monthly title; hire dates are never
used as a substitute for an incomplete title. Undated pages are flagged rather
than assigned a guessed month. Layout coordinates are required, as produced by
native and OCR document extraction. This is a template-specific parser, not a
universal inference of entry/exit from arbitrary time sequences.

An exit earlier than the paired entry in the same monthly row receives a one-day
offset before chronological pairing (including month/year boundaries). The source
page, line, original token and bounding box stay traceable. Existing parsers retain
their timestamp semantics.

After a parser correction, reuse canonical JSON documents:

```powershell
.\.venv\Scripts\python.exe src\scripts\run_pipeline.py --from extract_events --through summarize_shifts
```


## Clock movement alignment

For `orologio_presenza`, a direction printed below the time field may align
with the `ora:` label to the left of the numeric time. The same bounded
horizontal tolerance applies on either side. Multiple matching directions or
competing clocks remain unresolved; the parser does not infer a direction.

## Parser comparison and page checkpoints

All format parsers are evaluated on the complete document. Page routing uses positive format scores (document parser as tie-breaker); alternative events are never merged. Disagreement is retained in page evidence and requires review. Final page results are checkpointed under `.page_checkpoints`, keyed by the complete input, source context, parser code and options. Document-level parsing is repeated to preserve context; completed page validation and event construction are reused.

For positioned attendance rows with an unambiguous printed weekday, reject date conflicts across formats. Do not treat a print timestamp as an attendance period on positioned pages. Explicit printed dates must match the event day. Parser disagreement evidence includes the differing event signatures, not just counts.


## Extract Events provenance

Each published lot has an `events/run_manifest.json` in the same journalled
publication as the CSVs and page evidence. It records the declared parser
version, shared core code fingerprint, individual engine source fingerprints,
configuration, input content fingerprint, unique run ID, timestamps and stats.
The declared version starts at 1.0.0; bump it for intentional releases. The
code fingerprint also detects uncommitted changes and is intentionally
conservative (all core Python files). Checkpoints remain content-addressed and
are never reused across incompatible code/configuration or document context.
Run manifests are retained under `events/.runs/`; a running entry without a
completed publication may indicate an interrupted attempt. This is metadata
history, not a full archive of previous CSV generations. Normal document/page
errors can publish an incomplete generation; an exception before publication
keeps the previous generation. Re-running a lot does not download or OCR.

The Inspector displays the published version and live code comparison for
lots and pages; copied references include parser provenance. Legacy output
is explicitly marked. “Aggiornato (codice)” compares code and calendar year,
not current input files or a subsequently edited pipeline configuration.


### Run Extract Events across Blocco 2

From the repository root, using the existing block `indice.json`:

```powershell
python src/scripts/pipeline_supervisore_b2.py --block "runs/Blocco 2-input" --events-only --dry-run
python src/scripts/pipeline_supervisore_b2.py --block "runs/Blocco 2-input" --events-only
python src/scripts/pipeline_supervisore_b2.py --block "runs/Blocco 2-input" --events-only --only CROTONE CALTANISSETTA
```

Use the actual directory containing `indice.json`. The runner processes one
lot per subprocess, with the existing page checkpoints. It skips lots with
matching code, parsing settings and document-content fingerprints. It retries
missing or incompatible publications and file/parser failures. Stable semantic
review gaps do not cause repeated work. `--retry-incomplete` revisits them;
`--force` republishes even current lots but does not bypass valid checkpoints.
It continues after a failed lot, stops on Ctrl+C, and writes per-lot logs and
`Supervisione/events-report.json` (or `events-plan.json` for dry runs).
It never runs scan, OCR, document extraction or midnight filtering. The batch
invalidates downstream supervisor state without removing existing derived files.


### Explain incomplete page validation

The page evidence JSONL includes a `validation` section with explicit count
pairs for rows, candidate punches, supported output events and dated events.
Unmatched daily rows and unsupported output events are distinct review items
and appear in the unresolved evidence CSV and the Inspector. An unsupported
output event indicates missing independent validation, not a proven false
punch. Original classifications and event extraction rules are unchanged.
Older artifacts need a new Extract Events run for the additional details.
