# Three structural engines — Extract Events

This branch replaces the format-specific parser registry with exactly three engines:

- **explicit_punches**: lexical direction markers tied to a printed clock.
- **column_punches**: semantic E/U column headers and coordinates; dynamic number of columns.
- **movement_list**: complete printed date, clock and direction, including stacked fields.

No document-format profiles, employer routing, fixed coordinate templates or legacy parser wrappers are registered. Legacy source files are removed; the original documents and regression fixtures remain in their historical folders. Period/header decoding utilities are retained independently of routing.

## Processing

1. Read the page's final content-addressed checkpoint; reuse it if valid.
2. Scope the document to a single page. Detect day lines, clipped weekday evidence and bounded continuation lines without crossing page boundaries.
3. Run applicable structural engines. Group candidates by physical source anchors, accept complementary evidence, collapse agreement and withhold conflicting anchors. Preserve individual event engine IDs and diagnostic comparison details.
4. Resolve dates and validate weekday and calendar. Retain the existing event schema and quality report. Missing/ambiguous evidence is a review requirement rather than a guessed punch.
5. Persist the final page checkpoint. No document-wide alternative parser output is retained.

### Signed compact clocks in OCR tables

Version 1.1.22 keeps the original interpretation of column headings for
subsequent lines. The explicit engine also checks whether a header candidate
contains a literal EHHMM and UHHMM pair on an independently dated row.
This requires a complete printed monthly title, a unique heading with
Timbrature followed by Giustificativi, a bounded ordered day column,
a closing accounting label and at least two corroborating rows.
The title, headings, day and two clocks require OCR confidence of at least
90. Both original words must be inside the punch area and aligned with
their day. Labels alone, HMM, unsigned values and accounting totals cannot
supply events. The ordinary reconciliation and review gates still apply.

Run `python -m pytest -q tests/test_explicit_compact_pairs.py tests/test_printed_day_lanes.py`
for focused regression checks. The patch changes parser and checkpoint
fingerprints. Every changed layout must match the existing
`printed_punch_lanes.v1` selector. This inclusion alone does not establish
compatibility with any prior run or authorize a replay.

## Local verification

    python -m pytest -q tests/test_structural_engines.py tests/test_classic_delimited_columns.py tests/test_days_parser_router.py tests/test_parser_documents.py
    python -m pytest -q

Run against the annotated Caltanissetta pages with the same extract_documents artifacts as the baseline. Compare correct punches, missing punches, false positives and unresolved OCR/structure separately. The new synthetic test includes a glued weekday, delimited continuation, underscores in a clock, missing entry slot and accounting columns.

## Native page classification and daily-row recovery (Blocco 1, M1–M4)

Page classification remains independent of engine routing. A page with no
parsed rows is not automatically irrelevant. `page_relevance.accounting_document`
recognizes positive combinations of labels for payroll statements, absence
balances and attendance-accounting summaries. The new exclusion requires a
selected native layout and is vetoed by independently observed daily or
movement signals, candidate punches, uncertain signals, parser rows, emitted
events or engine errors. Print timestamps and duration-shaped values alone do
not establish attendance. The existing summary and administrative rules are
retained.

`parsers.punch_regions` distinguishes a labelled punch area from its adjacent
accounting area. Bare durations in the latter contribute diagnostic accounting
counts, not missing-punch candidates. Explicit direction signals remain
protected; an unlabelled clock cannot determine a direction.

`EMPTY_VALID` can be established without a known absence code when native
geometry proves a single labelled punch area (or E/U columns) is empty and at
least 20 distinct, consecutive, ordered daily cells are identified. All source
words in the daily section are inspected, including detached/unrecognized
tokens and the interval after the last known day until a positive summary
boundary or the page end. Conflicts, unresolved parser rows, missing row
matches and non-placeholder occupancy prevent closure. The existing coded and
textual absence rules still apply. The new proof does not depend on OCR-only
layout, and is intentionally conservative for short or fragmented calendars.

M4 extends the shared day-cell recognizer to explicit day/weekday pairs
separated by printed bars or delimiters and to bare day tokens with cell
borders in a corroborated, ordered day column. Source line/word anchors and the
weekday/calendar checks are unchanged. No extra engine or per-employer rule
is registered.

New positive proofs are recorded in page evidence `classification_evidence`
and the published `decision_reason` (`payroll_statement`,
`absence_balance_summary`, `attendance_balance_summary`, or
`native_empty_punch_region`). The historical decision and quality-state
contracts are unchanged. `tests/test_page_classification_evidence.py` protects
classification, geometry, conflicting evidence and source anchors.

Local Blocco 1 verification (2026-12-18, existing extracted artifacts, no
generation published): a targeted sample recovered 42 of 60 previously
unrecognized native empty-calendar candidates, leaving 18 unresolved; all 20
sampled Meyer accounting summaries were classified as `NON_ATTENDANCE`.
Across 33 complete control pages from 11 lots, the 1,201 timestamp/direction
pairs exactly matched the active Parsed artifact, including multiplicity.
The focused regression suite finished with 107 passes and the same three
pre-existing failures in classic delimited columns and parser document fixtures.
These are sample results, not a full-block coverage estimate.

## Known migration risks

- No actual Caltanissetta recovery count or full test result has been measured in this remote-only edit. The historical fixtures retain their event expectations so regressions are visible.
- Headerless layouts previously relying on fixed template coordinates (e.g. WORKFLOW) are deliberately not assigned directions without semantic evidence. Their legacy tests are retained as regression signals; inspect real pages and supply structural evidence rather than restoring format templates.
- An earlier exit clock alone is not treated as proof of the next calendar day. Existing overnight expectations must be checked against source semantics and downstream pairing.
- Existing text/OCR extraction is unchanged; clocks entirely absent from the source artifact cannot be recovered by this refactor.
- Existing checkpoint hashes are invalidated by the code change; subsequent runs can reuse final page checkpoints.
- The checked-in HTML catalogue is a historical snapshot; regenerate locally to see the new engine traces.
