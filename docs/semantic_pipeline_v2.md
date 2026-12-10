# Semantic Pipeline v2 — parallel rollout

The new flow is opt-in. The original structural engines and v1 artifact readers
remain intact until operational regression testing has been completed. Do not
use v2 for a released delivery before comparing it with the existing pipeline.

## Existing run (no OCR or reparse)

```powershell
$lot = "runs/Blocco 2-input/LATINA/artifacts"
python src/scripts/migrate_semantic.py --artifacts $lot
python src/scripts/merge_integrations.py --artifacts $lot
python src/scripts/filter_effective.py --artifacts $lot
```

Migration reads the published events, pages, evidence and available document
JSON, preserving the original files, review revisions and integration history.
If there is no evidence publication, migration fails rather than manufacturing
semantic entities. A missing or unverified layout revision yields no overlay;
legacy layout identity can be recovered when the original document fingerprint
matches. Existing incomplete legacy metadata remains unknown.

## New parse and review

```powershell
python src/scripts/parse_documents.py --config "runs/Blocco 2-input/LATINA/pipeline.json"
python src/scripts/generate_review.py --run "runs/Blocco 2-input" --lot LATINA
python src/scripts/integration.py validate <csv> --artifacts $lot
python src/scripts/integration.py ingest <csv> --artifacts $lot
python src/scripts/merge_integrations.py --artifacts $lot
python src/scripts/filter_effective.py --artifacts $lot
```

`extract_events.py` remains a compatibility entry point and publishes the old
CSV/evidence files as well as parsed artifacts. The unified `run_pipeline.py`
selects V2 explicitly with `--semantic-v2`; `run_semantic_pipeline.py` is a
compatibility wrapper. The same aliases, ranges and skips work in both modes:

```powershell
python src/scripts/run_pipeline.py --semantic-v2 --config "runs/Blocco 2-input/LATINA/pipeline.json" --from merge_integrations --through summarize_shifts
python src/scripts/crea_consegna.py --blocco "runs/Blocco 2-input" --destinazione Consegna-v2 --semantic-v2
```

The review is an external human/AI stage; it is not silently executed as part
of the runner. Merge can run with an empty integration history. The integration
CLI keeps partial ingest by default and `--strict` for atomic whole-batch
acceptance. `--origin manual_integration` records a manual submission. Optional
`word_indices` is a JSON array of page word IDs and `point` is a JSON pair of
normalized coordinates. Existing bbox uses PDF layout points. All old CSV
headers remain accepted. Tokens and points require a verifiable layout and
current review revision. Existing review packages and CSVs remain immutable.
V2 enables review of UNRECOGNIZED/UNSUPPORTED pages as well as PARTIAL/AMBIGUOUS;
closed pages remain protected. A page-level gap alone does not establish a valid
shift or make a page complete.

## Canonical artifacts

Each published stage has an atomic `run_manifest.json` pointer to an immutable
content-addressed generation:

```
artifacts/
  events/                         # compatibility parser publication
  documents/docs/                 # existing OCR/layout data
  parsed/run_manifest.json
  parsed/generations/<hash>/docs/*.json
  parsed/generations/<hash>/events.csv
  parsed/generations/<hash>/pages.csv
  parsed/generations/<hash>/gap_report.jsonl
  parsed/generations/<hash>/gap_summary.json
  integration/history.json
  integration/revisions.sqlite
  effective/run_manifest.json
  effective/generations/<hash>/docs/*.json
  effective/generations/<hash>/events.csv
  effective/generations/<hash>/pages.csv
  effective/generations/<hash>/gap_report.jsonl
  effective/generations/<hash>/merge_report.json
  filtered/run_manifest.json
  filtered/generations/<hash>/events.cleaned.csv
  filtered/generations/<hash>/removed_midnight.csv
  semantic_shifts/<filtered-hash>/{shifts,enrichment,aggregation}/
```

Use the manifest's `generation` value to resolve a directory; never glob all
historical generations into a count. Each JSON document contains pages with
flat entities, parent IDs, parser/integration provenance, spatial anchors,
quality, diagnostics and gaps. Layout boxes are normalized to the upright
layout, with `rotation_ccw` describing the transform relative to the rendered
source. The parser's exact event rows are projected into CSV; logical row
links are captured natively for new parses. In legacy publications lacking
logical links, event source lines are retained rather than guessing which
wrapped row owns an event. Unchanged document files can be reused between
semantic generations. Old generations are retained (no automatic deletion).

Merge reads the canonical parsed generation and accepted history, applies
existing validation/reconciliation and rechecks dependencies. Parser entities
are not overwritten. Redundant/conflicting proposals remain in the audit.
Generation manifests are published only after the stage completes; an old
manifest stays usable if publication fails. On Windows, parsed/effective/filtered
write directly into their final generation directory without a directory rename.
A per-stage OS writer lease protects concurrent publication. The `.complete.json`
receipt records SHA-256 digests for every expected output; it is written before
the atomic `run_manifest.json` switch. A retry rebuilds an unpublished incomplete
generation, or verifies and reuses a complete one. Completed generations are never
rewritten; corrupted completed outputs fail explicitly. Legacy manifests remain
readable, and the new publication protocol uses a separate generation identity
so it never overwrites a legacy generation. First publication with the new
protocol changes the generation ID once; rerun merge and filter to refresh their
inputs. Old `.stage-*` directories are not automatically deleted. File-level
atomic replacement still requires normal write permissions on Windows. Filter and v2 delivery reject a stale
parsed/effective/history generation. Legacy parser and semantic publications
are separate transactions; if semantic publication fails after legacy parsing,
run migration again before continuing v2.

The Inspector (both pages) offers Legacy, Parser and Effective views plus
entity/provenance filters. It reads canonical data without merging. Entities
without positions remain selectable; overlays are suppressed for mismatched
layout revisions. Semantic source overlays require a verified source PDF.

## Validation and rollout limits

The source-only archive did not include Latina or any operational artifacts.
Real-lot regression, performance on large lots, final count comparison, npm
build and browser/PDF alignment validation are required before the production
switch. Full Python suite collection in the available environment is blocked
by missing `holidays` (and one test import issue in some invocation modes).
The existing legacy review-directory test also fails on the unmodified source.
The migration adapter still uses the legacy event/evidence publication as its
input, and v1 supervision/checkpoint/reporting paths are intentionally kept.
Review validation still uses the shared legacy catalogue for compatibility;
review packages include canonical entities and gap report and verify revision
agreement. Downstream v2 count/shift stages use existing engines; their output
publishing behavior is unchanged apart from generation-scoped paths.

## Default progress logging

All semantic stage commands configure INFO logging to stderr. Migration, merge,
filter, review and integration commands print concise summaries by default;
use `--json` for the previous full structured stdout result. `--verbose` only
changes diagnostic verbosity. The full manifests and reports remain on disk.
`parse_documents.py` and `run_semantic_pipeline.py` continue to report progress
and outcomes via logging without dumping manifests. `core.pipeline.progress.progress_operation` provides a 15-second
heartbeat during blocking operations and a final outcome, and the shared
`track_progress` iterator counts items only after the consumer processes them.
Known totals include percentage and a provisional stage-local ETA when enough
measurements exist; stalled/unknown work is reported without an invented ETA.
Merge reports active, redundant and conflicting integrations; migration and
publication report document counts and reuse, and filtering reports removed
rows. Review and integration commands distinguish partial outcomes from full
success. Long Inspector requests report a request-ID heartbeat, without logging
query parameters or document contents. `--verbose` adds diagnostic detail.

## Block supervision and selective resume

Both coordinators accept an explicit semantic mode:

```powershell
python src/scripts/pipeline_supervisore_b2.py --semantic-v2 --block "runs/Blocco 2-input" --dry-run --through filter_midnight
python src/scripts/riprendi_blocco.py --semantic-v2 --plan-only --through filter_midnight
```

Remove the plan-only flag only after reviewing the plan and testing on an
isolated lot. State is stored under `.supervisor-semantic/` or
`.pipeline-resume-semantic/`, and block reports under `Supervisione semantica/`
or `Ripresa semantica/`. Canonical stages validate manifest identity and
required projections; valid legacy parser outputs can be migrated without
reparse. Derived shifts are isolated by filtered generation, and only their
mutable outputs participate in backup/rollback. The semantic supervisor uses
canonical gap reports instead of generating the old legacy review CSV. The
specialized legacy block-events command remains separate; use the unified
runner's selective parse option for individual lots.

Full runtime parity, real-lot count comparison, and browser validation remain
release gates. Legacy paths are intentionally retained until these pass.
