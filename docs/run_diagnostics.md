# Run diagnostics

`src/scripts/diagnose.py` is a read-only semantic audit for one or more lots
discovered by the ordinary `--run` / `--lot` scope. It writes one compact JSON
report outside operational artifacts; it never runs OCR, parsing, merge,
filtering or cleanup. See [commands](../PIPELINE_COMMANDS.md#diagnostica-di-un-blocco-o-lotto).

For registered Workspace lots, the command reads the C5 page index at one
revision. The default stage is Effective, with `--stage parsed` available for
the Parsed projection. `--baseline` compares reports from the same scope,
stage and profile and includes numeric deltas and gap reason deltas. Page
transitions require `--identities` in both reports and verified physical
identities for every page. These reports can include page references and source
hashes. The sections below describe the historical generation reports used for
lots outside Workspace. `--previous` applies to that historical path.

## What is measured

- Scan and Documents index counts, unaccounted source IDs and conflicting
  included/excluded IDs when both manifests exist.
- Parsed/Effective: pages, closed states, review flags, daily rows, document
  and employee counts, documents with pages but without events, states,
  decisions, classification reasons and page kinds grouped by state.
  `documentary_states` counts documentary evidence independently from
  `functional_states`; historical generations without functional states
  contribute only to the former. `page_states` retains the published labels
  for exact comparisons across the migration.
- Published gap states, open gap types and reasons. Generations with a v2 or v3
  gap summary also expose published categories, priorities, AI event coverage
  and delivery counts (not a live delivery recalculation).
- Ready events in the stage CSV, grouped by origin. Filtered also reports
  input, output and removed-midnight counts.
- Generation identifiers and freshness against the pipeline's existing
  dependency predicates. Published-but-stale and pending data are visible
  and explicitly counted as non-current; a diagnostic success does not
  certify readiness for delivery. Missing stages are distinct from zero.

The report uses verified stage CSVs, gap summaries and gap JSONL files, not
each canonical document. Checksums are verified for files actually read;
this is not a full integrity audit. Employee identifiers, page references,
event timestamps and raw document text are not included. Native/OCR
classification needs source-page evidence and is not included in this fast
summary. Counts pooled across lots use lot-local identities; employee and
document counts are not globally deduplicated.

Older generations retain raw gap counts; v2/v3 aggregate metrics cover
only the lots with `lots_with_published_v2_summary` (the existing field name)
and should not be read as
whole-block totals when that count is lower than `published_lots`.
Delivery priorities were added after the initial v2 publication and have
their own `lots_with_delivery_priorities` denominator.

## Comparing parser improvements

Save a report before recomputing Parsed, then pass that report to
`--baseline`. The report records each immutable stage generation, so prior
page and event rows can be reread without storing private page-level data in
the diagnostic file. Keep those generations until the comparison is done.
Missing historical artifacts produce a partial result rather than guessed
transitions. Lots/stages absent from the baseline are marked no_baseline.

For a quick comparison without a preceding report, `--stage parsed
--previous` works only if exactly one *other* completed generation exists.
It does not infer a chronological predecessor from file times and cannot
prove that the alternate completed generation was ever active.

Transitions compare the file ID and page number, distinguish additions and
removals, and count unchanged states as well. Event changes compare a
multiset of file ID, physical page, timestamp and direction; a correction
appears as removal plus addition, and duplicate occurrences are counted
separately. Filtered generations have no page transitions. No claim is made
that newly emitted punches are correct without inspection of source evidence.

The CLI returns nonzero on errors, with successful lots retained in the
report. Logs go to stderr with shared INFO progress and heartbeat; stdout
remains short unless `--json` is explicitly supplied.
