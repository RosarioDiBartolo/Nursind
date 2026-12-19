# Semantic Pipeline v2 — parallel rollout

## M4.5 · Residual diagnostics

`merge_report.json` includes a versioned `diagnostics` projection. Read
`diagnostics.by_page[page_ref]` for page details. Use the existing
`merge_integrations.py` command to update the report. When the materialized
inputs already match, the update reuses the canonical documents, CSVs and
gap files, verifies their checksums before activation and publishes a new
immutable generation. Running it again with the same inputs and policy
reuses the generation. Downstream filters are pinned to generation IDs.

The residual gap status is authoritative for the functional page state.
[Functional page states](functional_page_state.md) are shared by all canonical consumers. Extraction completeness answers a separate question. A page may
have all observed punches extracted while direction still needs verification.
The projection does not add events, change manual decisions or grant review
permission. An empty AI response cannot establish completeness.

| Metric | Unit and interpretation |
|---|---|
| extraction | Pages classified as complete, partial, unknown or not_applicable. Empty-valid and non-attendance remain separate from complete attendance pages |
| reliability | Pages needing review, with inferred directions, with unverified expectations, without alerts, unknown or not applicable. A blocking issue takes precedence |
| traceability | Pages with spatial warnings, no alerts or unknown because there are no entities |
| categories, priorities | Each OPEN gap counted once in each distribution. Neither distribution counts missing punches |
| inferred_events | Ready events whose current direction was inferred by alternation, even without an open gap |
| spatial_issues | Entity warnings for missing positions or unverified AI boxes. Independent of extraction |
| blockers, residual_reasons | Pages per remaining cause. A page can contribute to multiple causes |
| ai_issues | Unresolved AI decisions. Exact matches to protected ready events are excluded |

Expected E/U targets generated from rows are low priority. A date supporting
only those targets is low priority unless conflicting. A missing event is a
critical **candidate** with a structured clock, date and direction whose clock
is absent from eligible events on that page. Cross-page duplicates are still
possible. Conflicts, uncertain dates, missing periods, ambiguous assignments
and unknown directions retain their own categories. A unique final match
with a direction inferred by alternation is a reliability warning. Graphic
warnings do not close or block semantic gaps.

When checking a page review, unresolved movement and clock warnings can be
discounted only with a documented recovery or linked inferred punch, ready
events and no outstanding hard blockers. Unknown causes, unproven absence,
manual review, unresolved AI decisions and validation errors remain visible.
Explorer derives the same classification from the selected generation, even
for older reports. It never writes a resolution while displaying a page.

## Effective diagnostics (merge algorithm 19)

The [gap reconciliation contract](riconciliazione_gap.md) defines direct and
indirect proofs. Both RESOLVED and COVERED leave the open queue. Count
OPEN to COVERED separately using gap_resolution.newly_covered.

Run `python src/scripts/merge_integrations.py --run $run --lot $lot` to replay
accepted history and the saved AI observations. When AI input exists the
manifest also requires `ai_gap_policy=ai-gap-v8`. Old generations remain
readable by explicit ID. Consumers requiring current inputs must remerge first.
No new parser or model run is needed for unchanged inputs. Check downstream
generation references before using earlier filtered outputs.

After collision rollback, only unique, eligible final events can support AI
matches. Multiple aliases of the same punch may share one witness.
A missing dependency, cycle, unexplained contradictory date or competing event
keeps the affected gap open. A protected exact match preserves independent
proof without providing new evidence. Manual classification creates or acknowledges evidence-bound gaps; the final
functional state is computed from the resulting residual gaps. Graphical warnings alone do not change completeness.

The existing `merge_report.json` retains `counts`, `history`, AI decisions,
`gap_states`, `integration_anchors`, `effective_complete` and sparse
`quality_by_page`. The latter also includes changes to individual gap states.
The report compares the current Parsed and Effective documents, independently
of any earlier Effective generation.

| Field | Meaning |
|---|---|
| gap_resolution | Status transitions per page and gap ID, including NEW records, methods, OPEN to RESOLVED and RESOLVED to OPEN totals |
| gap_categories | Status counts by reviewability, for parsed and effective |
| graphical_warnings | Counts by entity type and warning, separate from semantic gap totals |
| page_states | All page states for each stage. The settled count includes READY, EXCLUDED and CLOSED_WITH_LIMITATIONS |
| review_required | Count of flagged pages at each stage |
| pages_with_reviewable_gaps | Pages with at least one reviewable OPEN gap, independently of admission to a review batch |

Use the generation's `pages.csv` and `gap_report.jsonl` for details.
`gap_summary.json` counts all final statuses. A page review may summarize
multiple individual gaps. Never treat a gap count as a count of lost punches.

The semantic flow is the canonical operational CLI. Structural engines retain
raw documentary labels for evidence and historical readings. Regenerate the
canonical generations before consuming the new functional state contract.

## Recover an existing publication (no OCR or reparse)

```powershell
$run = "runs/Blocco 2-input"
$lot = "LATINA"
python src/scripts/parse_documents.py --recover-publication --run $run --lot $lot
python src/scripts/merge_integrations.py --run $run --lot $lot
python src/scripts/filter_events.py --run $run --lot $lot
```

Migration reads the published events, pages, evidence and available document
JSON, preserving the original files, review revisions and integration history.
If there is no evidence publication, migration fails rather than manufacturing
semantic entities. A missing or unverified layout revision yields no overlay;
legacy layout identity can be recovered when the original document fingerprint
matches. Existing incomplete legacy metadata remains unknown.

## New parse and review

```powershell
python src/scripts/parse_documents.py --run $run --lot $lot
python src/scripts/review.py generate --run $run --lot $lot
# Adapt returned readings into observations.v2 JSON next to the ZIP; see agent_observations.md.
python src/scripts/review.py collect --run $run --lot $lot
python src/scripts/merge_integrations.py --run $run --lot $lot
python src/scripts/filter_events.py --run $run --lot $lot
```

Parse Documents still publishes internal event CSV/evidence files before publishing parsed artifacts. The recovery flag replaces the old standalone migration command. The legacy supervisor still uses explicit --config mode; use --run for V2:

```powershell
python src/scripts/run_pipeline.py --run $run --lot $lot --from merge_integrations --through summarize_shifts
python src/scripts/crea_consegna.py --run "runs/Blocco 2-input" --destinazione Consegna-v2
```

The review is an external human/AI stage; it is not silently executed as part
of the runner. Merge can run with an empty integration history. The integration
CLI keeps partial ingest by default and `--strict` for atomic whole-batch
acceptance. `--origin manual_integration` records a manual submission. Optional
`word_indices` is a JSON array of page word IDs and `point` is a JSON pair of
normalized coordinates. Existing bbox uses PDF layout points. All old CSV
headers remain accepted. Tokens and points require a verifiable layout and
current review revision. Existing review packages and CSVs remain immutable.
V2 selects only REVIEW_REQUIRED in the current canonical generation; documentary
parser labels alone never authorize review. Settled pages remain protected. A page-level gap alone does not establish a valid
shift or make a page complete.

All semantic stage commands use --run and optionally --lot. Without --lot,
they process all discovered lots independently; failures are reported without
stopping other lots and the exit code is nonzero if any lot failed.
Configured stages load <run>/<lot>/pipeline.json and require its output to
match <run>/<lot>/artifacts. Direct integration export/validate/ingest requires
--lot because the input/output is a single lot. Semantic stage JSON output is
{"lots": {<lot>: <result>}, "errors": {<lot>: <message>}}; manifests on disk
are unchanged. The old --artifacts/--config flags are removed from these
semantic CLI entry points. The runner uses V2 with --run; --config is reserved for legacy coordinators.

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

Explorer is the only operational frontend. It offers Parsed, Effective and AI
views and reads canonical data without merging. Entities without positions remain
selectable; overlays are suppressed for mismatched layout revisions. Semantic
source overlays require a verified source PDF.

## Validation and rollout limits

The source-only archive did not include Latina or any operational artifacts.
Real-lot regression, performance on large lots, final count comparison, npm
build and browser/PDF alignment validation are required before the production
switch. Full Python suite collection in the available environment is blocked
by missing `holidays` (and one test import issue in some invocation modes).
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
`parse_documents.py` and `run_pipeline.py` continue to report progress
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

## Incremental merge

The effective manifest records a merge algorithm version and a semantic input identity for each document (parser document hash and reconciled history, including statuses). A changed history still requires a lot-wide parser catalogue and reconciliation to detect cross-page conflicts. Only history-bearing pages whose inputs changed are materialized again; identical documents reuse their published hashes and immutable file bytes, and unchanged historical pages within a modified document can be reused when the parser generation is unchanged. Parser data are never modified; only mutable page dictionaries are copied. The CSV and gap-report projections remain complete lot-wide outputs and are regenerated for a changed generation. Reused files are checked against the prior completion receipt during the final checksum pass, without decoding and hashing their canonical JSON a second time. No hard links are used. If parser generation, history and algorithm version are unchanged, verify the parsed and effective receipts and return the existing manifest without rebuilding or rewriting it. The first merge after upgrading may rebuild input identities; later merges reuse them. Bump MERGE_ALGORITHM whenever materialization/reconciliation semantics change.

## Adoption of already migrated lots

Run `python src/scripts/parse_documents.py --run $run --adopt-existing` before retiring old artifacts. This verifies every current parsed generation and its original parser revision, then stores a provenance receipt under `parsed/sources/` without changing the generation ID or accepted integrations. Subsequent Parse Documents uses a private checkpoint/work directory under `parsed/.parser-work/`; its temporary CSV projections are removed after the canonical publication succeeds. The Inspector reads the canonical projections and document diagnostics. Do not remove a pending workspace or an unadopted source.


### Dismissione operativa V1 e ripresa V2

Dopo la migrazione, adottare le generazioni esistenti senza rifare il parsing:

```powershell
python src/scripts/parse_documents.py --run "runs/Blocco 2-input" --adopt-existing
python src/scripts/run_pipeline.py --run "runs/Blocco 2-input" --verify-retirement --json
```

Il controllo è in sola lettura: richiede ricevuta sorgente, generazioni parsed/effective/filtered correnti e checksum validi. Elenca cartelle V1 candidate alla **archiviazione manuale**, non autorizza cancellazioni automatiche. Fermare tutti i processi prima di spostarle; conservare report storici e hold diagnostici. `Supervisione/` a livello di blocco va esaminata separatamente. Non toccare `documents/`, `integration/`, `review/`, `parsed/`, `effective/`, `filtered/` o `semantic_shifts/`.

Il runner ordinario V2 è `run_pipeline.py --run ...`. Con `--resume` verifica il censimento locale e i documenti e riusa il parsing soltanto quando generazione sigillata, input, configurazione, anno e versioni dei motori corrispondono. Anche il fingerprint globale del parser deve corrispondere; un aggiornamento del codice può rendere necessario un nuovo parsing. L'adozione è distinta dalla ripresa: per non riparsare, adottare e selezionare solo merge/filtro. Merge e filtro possiedono già riuso per generazione; le elaborazioni turni sono rieseguite. `--dry-run --resume --json` mostra il piano indicativo senza scrivere. Gli entry point pubblici dei vecchi supervisori sono rimossi. I moduli interni storici e la modalità `--config` restano per i test e le run non migrate; il runner rifiuta questa modalità su lotti con una pubblicazione parsed.

## Page classification revisions

The page revision API may append SET_PAGE_STATE / RESET_PAGE_STATE operations to the same
lot integration history. Decisions carry a reason, source identity and exact
canonical page revision. Stale decisions are conflicts, not silently replayed.
Merge publishes parser_state, computed_state, effective_state, state_origin and
state_history; original Parsed Documents and the individual gap states are not
edited by classification changes. A manually closed page is skipped by new
review generation and rejects new CSV and observation submissions, including
previously generated batches. Generate Review, Validate and Ingest use
`core.integration.review_policy` with current, reconciled manual decisions.
Reset restores parser admission; stale decisions do not grant permission.
Reopening originally closed parser pages permits review and verified additive
CSV proposals (row-date/new-event when no parser targets exist). Parser dates
and events remain protected: reopening does not authorize corrections/deletions.
The exported context retains the parser state and exposes review_policy with
its effective admission state. Ingest stores review_authorization with the
manual decision ID, canonical page revision and PDF digest; reconciliation can
retain those accepted additions after closing/resetting admission, while an
incompatible canonical revision invalidates that authorization. Existing
additive integrations remain unchanged. The operator must refresh any stale
effective/filtered generation; no OCR or parser replay is required for a page
classification change. The page revision API can edit only published canonical pages; the old Inspector UI has been retired.

## Documentary observations (initial contract)

The same integration validate/ingest service accepts a JSON file with schema
`nursind.observations.v1` and an `observations` array. Use the exact canonical
page_ref and revision. Each observation contains time, direction, optional date,
optional daily_row_id, and a spatial_anchor with coordinate_space and exactly
one of bbox, point or word_indices. Coordinates are normalized to [0,1] with
top-left origin. `upright_layout_normalized_top_left` uses the sealed layout
revision; `pdf_rendered_normalized_top_left` refers to the displayed original
PDF page (including its PDF rotation), requires the frozen PDF digest and does
not depend on OCR. PDF-coordinate observations are retained but are not yet
mapped to layout overlays.

Example:
```json
{"schema":"nursind.observations.v1","observations":[{"page_ref":"docs/card.json#p1","revision":"<exact revision>","time":"14:35","direction":"U","date":null,"daily_row_id":null,"spatial_anchor":{"coordinate_space":"pdf_rendered_normalized_top_left","bbox":[0.42,0.61,0.48,0.63]},"model":"model-label","evidence":"Printed exit"}]}
```

Source is assigned by ingest (--origin ai_integration or manual_integration);
observations have their own content-derived identity and never modify original
or effective events by themselves. Merge publishes pending observations and
conservative spatial candidate matches, not CREATE/UPDATE/DELETE decisions.
A missing reading never implies deletion. JSON reports preserve complete
proposals. Unassigned events may have the page as parent; event extraction and
pairing readiness are independent. Events without a timestamp remain in the
canonical document and do not enter the ordinary pairing CSV.


## P0 integrity audit (2026-12-12)

Generate Review requires the canonical parsed manifest and no longer requires
legacy events CSV/evidence files. Adopt migrated parsed generations before
retiring their legacy inputs. Filter, shift consumers and delivery verify the
parsed/effective completion receipts and checksums; consumers of filtered data
also verify all filtered artifacts. Missing receipts or altered files stop
consumption. This adds full file reads before downstream use. CLI stdout modes
are unchanged; integrity progress uses the shared INFO logging and heartbeat.
See [audit findings and limits](notes/audit-p0-2026-12-12.md).


## AI anchor admission (BUG-05)

The shared submission service enforces semantic-anchored-v1 for CSV submissions
with origin ai_integration, including direct validate/ingest. Passing
anchored_contract=False cannot disable it. Known localized candidates and
physical row dates may inherit anchors; unseen punches require explicit layout
coordinates. AI submissions require the current canonical page revision.
Explicit human operator submissions keep their manual contract; existing history
is preserved. JSON documentary observations retain their separate coordinate
spaces: PDF coordinates require source identity and do not require OCR geometry,
while layout coordinates require the verified layout. Neither observation space
materializes corrections by itself. OCR-change reconciliation remains BUG-07.


## Stale evidence reconciliation (BUG-07)

Reconciliation reports source_status, spatial_status, context_changed,
semantic_status and conflict_reasons independently of the final status.
Semantic compatibility describes the current parser context, not documentary
truth. A spatially verifiable position does not override semantic conflicts.
A changed context does not invalidate a PDF-coordinate observation when the
same source digest/page remains verifiable. Such observations remain pending;
they never create/update/delete entities. Layout observations require the
same verified layout revision. Layout positions whose frame changed or became
unavailable require review; they are not silently reprojected.

Synthetic row-date/new-event target syntax alone does not preserve eligibility:
active additions require a current verified anchor when replayed across context
changes. If the source cannot be verified or the layout anchor is obsolete,
they become conflicting and are excluded from effective event materialization.
An unchanged verified layout can remain valid across parser-context changes;
semantic checks and dependencies still apply. Current manual/legacy unanchored
submissions keep their contract on the exact accepted context. Legacy additions
without source/position proof cannot be automatically replayed on a new context.
Already parser-resolved redundant values do not materialize old integrations.

History bytes, accepted values, original anchors and IDs are preserved. Pending
layout observations with changed semantic context emit REVIEW_CONTEXT instead
of matching current parser entities automatically. PDF observations retain
REVIEW_COORDINATES because PDF/layout mapping is not implemented. Missing or
changed source evidence is explicit; it does not delete historical records.

MERGE_ALGORITHM is now 5. Consumers and Inspector share the versioned freshness
predicate: generations built by older reconciliation rules require a new merge,
even if parser/history IDs and file checksums still match. Run Merge Integrations
and Filter Events again before shifts/delivery; OCR and parsing are not required
just to apply the new reconciliation rules to existing canonical data. Existing
generations remain immutable. Inspect conflicting items before relying on counts.

## Sparse observations and event revisions

The current public agent contract is observations.v2; see
[agent observations](agent_observations.md). The earlier v1/CSV sections above
describe their retained contracts. Documentary v2 admission is independent of
page closure; entity mutations still use the shared review policy. Merge version 6
replays approved event revisions with attribute provenance and global chronology
checks. Incomplete events are retained but excluded from pairing. With internal
revisions, changed-history merges replay all pages to preserve global integrity;
immutable unchanged document bytes can still be reused. No parser data are changed.
