# Saved calendars and adjacent monthly summaries

The ordinary parser records an independent calendar in
`_evidence.structural_orientation` when exactly one relative quarter turn
has the centered punch header, a local period and the complete ordered
day/weekday sequence. Read `rows` by original word index. The region belongs
to the derived frame only. Recreate it with `saved_frame.turn(layout, delta_ccw)`
and verify both fingerprints before using the region. Original lines, event
anchors and page layout revisions stay in the source frame. Unsigned clocks
remain observations. Never infer a first entry from their order.

For an adjacent continuation, supply both pages of one PDF in physical order,
the source SHA-256, employee and employee ID. The previous page needs a title
and identity heading. The second needs its own printed summary. Calendar
bounds, weekdays, ordered columns and explicit signs must agree. Empty positions
are counted from the header. A cell with no aligned token gives no evidence of
absence. A new identity heading, incomplete title or conflicting previous
period blocks the join. Existing independently dated events retain their dates.

On saved replays provide `source_context["prior_periods"]` keyed by string
physical page number for both pages. Values are [year, month] from the bound
preimage or null for a verified missing period. A layout-only slice without
these keys cannot establish a join. These values only veto conflicts. Verify
the PDF, layout, alias, identity and historical bindings before constructing
the slice. A fresh extraction with source identity has no access to Workspace
history. Do not treat it as a historical replay.

Invalidate the page and its immediate successor on a changed reading.
`_evidence.adjacent_period` records both layout revisions, witness indices,
positions and veto reasons. Page date anchors refer only to the local summary.
Recompute expectations before any regional request. Parsed output does not
replace accepted events.
