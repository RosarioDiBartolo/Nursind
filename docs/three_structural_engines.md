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

## Local verification

    python -m pytest -q tests/test_structural_engines.py tests/test_classic_delimited_columns.py tests/test_days_parser_router.py tests/test_parser_documents.py
    python -m pytest -q

Run against the annotated Caltanissetta pages with the same extract_documents artifacts as the baseline. Compare correct punches, missing punches, false positives and unresolved OCR/structure separately. The new synthetic test includes a glued weekday, delimited continuation, underscores in a clock, missing entry slot and accounting columns.

## Known migration risks

- No actual Caltanissetta recovery count or full test result has been measured in this remote-only edit. The historical fixtures retain their event expectations so regressions are visible.
- Headerless layouts previously relying on fixed template coordinates (e.g. WORKFLOW) are deliberately not assigned directions without semantic evidence. Their legacy tests are retained as regression signals; inspect real pages and supply structural evidence rather than restoring format templates.
- An earlier exit clock alone is not treated as proof of the next calendar day. Existing overnight expectations must be checked against source semantics and downstream pairing.
- Existing text/OCR extraction is unchanged; clocks entirely absent from the source artifact cannot be recovered by this refactor.
- Existing checkpoint hashes are invalidated by the code change; subsequent runs can reuse final page checkpoints.
- The checked-in HTML catalogue is a historical snapshot; regenerate locally to see the new engine traces.
