# Complete weekday-only monthly cartellino grids (v1.1.12)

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
