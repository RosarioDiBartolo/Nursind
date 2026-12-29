# Complete weekday-only monthly cartellino grids

## Contextual header and weekday evidence

The ordinary parser tries the literal proof first. A second attempt requires
an ordered day lane, Orario and Anomalie, observed alternating E/U pairs
numbered from one, and the complete monthly evidence below. It accepts
`iiorno`, `Glorno`, `dorno` or `5iorno` in the day lane. A single aligned
`tun` can represent Monday between Sunday and Tuesday. Split `Lsc 2` requires
the numbered prefix through Ent 3, non-overlapping tokens and regular spacing.
The interpretation and original word index travel in
`weekday_complete_grid.interpretations`. Source words and boxes stay intact.

`weekday_only_grid.v2` selects potential grids before calendar rejection.
The v1 selector retains the literal proof for previous manifests. A selector
hit alone provides no authority to replace events or clear review history.
Unconsumed compact cells ending in 0 or o carry center and bounding-box slot
evidence in `uncertain[].compact`. Their marker and time remain unverified.

## Problem and admissible evidence

Some scanned monthly cartellini physically omit the day numeral on the left,
while every weekday, the monthly title, and the directional punch columns remain
visible. A generic footer contains `saldo` or `riepilogo`, so loss of daily row
recognition previously made an attendance table appear to be a summary.

The `weekday_only_grid` strategy is deliberately narrower than a generic date
repair. It requires a unique literal named month/year Cartellino Unico/Orario
title, a detected observed alternating E/U header with an explicit day lane,
exactly all 28–31 weekday labels in calendar order including empty daily rows,
regular observed row pitch and lane alignment, the first row adjacent to the
header, and the final row adjacent to one literal calculation footer. Partial,
ambiguous, mixed explicit-day, malformed-header or irregular grids fail closed;
no filename/date fallback and no fabricated OCR coordinates.

The day lane ends at the midpoint between the observed `Giorno` header's
right edge and the next header's left edge. Only tokens in that lane can
prove or contradict a day label: small numbers in accounting columns do not
become numeric dates. Every occupied day cell must contain exactly one known
weekday; unknown or duplicate cells, inconsistent order, conflicting literal
month/year titles and incomplete rows fail closed. A recognized but invalid
weekday-only grid produces unresolved `weekday_calendar_*` evidence and does
not fall through to numeric daily-row guesses elsewhere on the page.
Explicit numeric-day tables retain their existing parser path. This extends
the shared geometry proof, without lot names, source identifiers or special
dates in the parser. Other monthly-title/header/footer families remain outside
this conservative strategy until their boundary evidence is supported.

The inferred date is explicitly marked `complete_weekday_calendar_geometry`;
its raw numeric date is absent and the actual weekday word is the anchor. Use
only observed directional columns. Exact punctuation, recognized trailing OCR
qualifier glyphs and bounded two-token clock fragments are normalized only in
this proven grid. Retain the original token(s), source word range and marker;
never infer qualifier semantics. A widened left-aligned single-clock word may
use a slot only with corroborated left edges from at least three other rows.
Accounting columns and joined multi-slot tokens are not silently split.

## Coverage and selective publication

Calendar completeness is not clock completeness. Even a structurally complete
recovered page remains `PARTIAL` with `weekday_grid_content_coverage_unverified`
until an independent content review. Unresolved cells, including merged word
regions spanning multiple E/U slots, remain individually reviewable where
geometric evidence exists. No new OCR or parser publication is implicit.

D9 selectors `weekday_only_grid.v1` and
`d11_lecco_continuation_short_date_extra_o_weekday_grid.v1` permit exact scoped
replay only under the existing source, layout, page origin, READY and source
history protections. The cumulative selector includes earlier changes when the
historical ancestry requires them. Use protected scoped v2 for source-bearing
documents. Do not relabel or force-replay previous pages outside the exact
verified scope. Existing AI/manual events have priority; identical content is
not a reason to duplicate or replace a correct existing event.

## Frozen diagnostic replay, 28 December 2026

Artifacts: `runs/diagnostics/attendance-preview/weekday-calendar-general/`.
`baseline.json` records receipt identities and the previous parser;
`summary.json` records the new fingerprint, per-case multiset deltas,
possible date/direction changes, durations and PROPOSAL_ONLY disposition.
Inputs and before/after details remain local and are not committed.

| Frozen source | Previous parser | Updated parser | Added / removed |
|---|---:|---:|---:|
| Pisa AOUP 2024, p24, Medium | 0 | 46 | +46 / -0 |
| Same p24, original OCR | 46 | 46 | +0 / -0 |
| Mantova, p10, Medium | 6 | 6 | +0 / -0 |
| Ragusa, p1, Medium | 0 | 0 | +0 / -0 |

Pisa p24 has 31 proven weekday rows in October 2023 and observed E/U columns.
The original PDF crop was inspected. All 46 new-OCR events equal the original
OCR multiset of (timestamp, direction): no missing values, extra occurrences,
or changed dates/directions. The new page remains PARTIAL with
`weekday_grid_content_coverage_unverified`. The cause was a small accounting
number on an otherwise empty weekday row being mistaken for a numeric day.
Existing clock normalization, raw tokens, source anchors and E/U assignment
were reused without changes.

The four frozen comparisons took approximately 0.49 seconds of parser work.
49 focused tests passed across weekday grids, short dates, structural engines
and extraction traceability, including leap years, missing/duplicate/unknown
rows, conflicting periods, lane displacement and absent boundary evidence.
Only Pisa p24 was identified as newly recoverable in this bounded sample;
the other cases are controls, not new candidates. No global discovery, OCR,
GPU, AI review, Workspace write or publication was performed. These results
do not establish recall on untested families or authorize replacing LIVE data.

## Compact clocks and printed day lanes (1.1.18)

After proof of the complete weekday grid, a single four-digit HHMM token
can use the same clock conversion as explicit punches. Require an observed
E/U slot, a fully contained box, no competing word in the cell and the
same minimum confidence (90) as for two digit fragments. Preserve the raw
word and record weekday_grid_compact_hhmm. Five-character compact cells
remain unresolved in this grid. The earlier D9 rules outside this grid
are unchanged.

In a bounded Timbrature table, long E/U numbers in the body are not
column labels. E1 and U1 retain their meaning. Without a printed day
heading, require a monthly title, an ordered aligned lane of at least
three unique printed days and a complete literal pair inside the punch
region. Decorated duplicates veto a day. Never interpolate a missing day.
For a bordered Data column, require repeated outside bars and agreement
between the weekday and the known period before accepting an isolated i
at that same border. No period is transferred between pages.

The printed_punch_lanes.v1 selector combines weekday_only_grid.v2 with
Data and Timbrature tokens before rejection. It does not declare a
compatible transition or authorize replacement of Effective events.
