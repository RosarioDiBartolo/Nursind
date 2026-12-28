# Shared Logic Registry

Offline Extract uses `documents/offline_sources.py` under the S1 lot lease.
It shares `collection.plan.assignment_id` and `matches_binding` with Collect,
the S2 PDF resolver, and the same acquisition, page tasks and document
publication as direct Extract. See `tests/test_extract_offline.py`.

Component benchmark: `tools/benchmark_dataset.py` selects from verified
Parsed page CSVs and freezes complete source documents; `benchmark_storage.py`
owns receipts and input checksums. `benchmark_experiment.py` reuses production
`extract_document_pages`, `process_many_text_rows`, and `publish_from_directory`
without operational paths or Workspace sync. `benchmark_comparison.py` compares
multisets on common successful cases with independent optional labels. PDF
acquisition reuses `ocr_benchmark_sources.BenchmarkSources`. See
`docs/benchmark.md` and `tests/test_benchmark.py`.

`semantic/page_state.py` owns functional page states and the canonical review
predicate. `semantic/ocr_gaps.py` owns concrete OCR evidence gaps. See
[the functional contract](functional_page_state.md).

Adaptive OCR M1–M3: `documents/ocr_image.py` owns reversible deskew and raster
cleanup; `ocr_structure.py` owns observed day/column evidence and orientation
selection; `ocr_table.py` owns bounded header/day/punch region retries and
conservative merging. `ocr.py` coordinates RapidOCR (adapter `rapid_ocr.py`) and optional Tesseract fallback and leaves the canonical
layout/coordinate contract unchanged. `documents/versioning.py` records fingerprints of
the new modules and imaging dependencies as provenance, not reuse keys. Regression coverage: `test_ocr_adaptive.py`,
`test_document_ocr.py`, and `test_structural_engines.py`.

The [Effective gap contract](riconciliazione_gap.md) is authoritative for
reconciliation. `semantic/gap_coverage.py` projects indirect event, row and
month evidence before dependency traversal. Use `semantic/gap_association.py` for secondary matches and audited AI edits. Test with `test_gap_coverage.py` and `test_gap_v4.py`.

Manual missing period entry uses `integration/manual_period.py` for fill-only
admission and the ordinary `integration/history.json` + period materialization.
Explorer's deferred publication exception is limited to a verified suffix of
these entries; downstream freshness checks remain unchanged. AI date resolution
records the manually established month and keeps observed time/verso provenance.

Explorer persistent read model: `explorer/index_projection.py` projects canonical
page data once; `explorer/index_store.py` owns the atomic SQLite derivative,
schema/policy identity and read cache. It uses `delivery_gaps.page_selection`
for both manual states and `DeliveryGaps.add_selection` for current aggregation.
The list and block dashboard share this projection. Existing generations can
be indexed by `rebuild_explorer_index.py` without semantic publication.

M4.5 residual categories live in `semantic/gap_diagnostics.py`.
`semantic/issue_priorities.py` owns the operational severity mapping; final
observation representation comes from `event_coverage.py`, and membership in
the delivery remains in `delivery_gaps.py`. Explorer uses backend priorities
without reclassifying residual observations in its filters.
`semantic/diagnostics.py` owns the shared page evaluation, spatial warnings
and counters for the report and Explorer. `semantic/diagnostic_publication.py`
updates a report only when its input generation is already current. Bump
the diagnostic policy when changing derived semantics. Exercise this with
`tests/test_residual_diagnostics.py` and the Explorer tests.

Effective diagnostics use `semantic/gap_resolution.py` for historical targets,
`semantic/gap_evidence.py` for final evidence, and `semantic/ai_quality.reassess`
for dependency closure and page status. Explorer reads the published gap
states. `semantic/quality_report.py` compares the original Parsed
snapshot with final pages. Check freshness with `effective_inputs_match` before
consuming a generation. Test with `test_ai_quality.py`, `test_ai_review_apply.py`
and `test_semantic_pipeline.py`.

Direct AI effective publication: discovery searched merge/effective/observation,
read semantic merge, publication, downstream, observation admission and revision
materialization. review_inputs shares manifest routing and direction completion
with receive. ai_review_materialization reuses evaluate_v2, event_attributes,
refine_position, revise_event/create_event; accepted history is replayed by the
existing merge. ai_review_apply and ai_review_trial orchestrate input binding and
isolated snapshots; semantic publication, integrity receipts, leases and filtering
remain canonical. ai_review_state shares policy/input freshness with downstream
and Inspector. CLI parsing remains in simple_review_cli, no legacy collect path
or CSV conversion is added. No source or accepted history is removed.

Full Batch period/position review: discovery reused request_settings and
observation_payload from openai_benchmark and the pilot contract module.
prepare_batch_run persists the selected profile in immutable run configuration;
publish_batch_results decodes with that saved profile, defaulting to minimal
only for previous runs. Notebook v6 and the pilot share the same contract.

Five-page period/position pilot: discovery searched period, bbox, contract and
benchmark helpers and read openai_benchmark, observation_contract and adapters.
benchmark_extended_contract extends the existing schema, reuses canonical field
validation and selects previous complete attendance pages locally. The pilot
reuses run_benchmark transport, progress, checkpoints and public-v2 adaptation.
The legacy minimal profile and Batch state remain unchanged.

Review direction completion: discovery searched direction/infer/alternation in
src and docs, existing helpers and definitions, then read observation_contract
and observation_adapters. review_directions reuses normalize_observation and
implements only page-local alternation of missing event directions. receive
calls it before canonical admission and retains indexed inference provenance
in page metadata; notebook output and approved revisions remain untouched.

Folder mapping reuses `core.pipeline.steps.run_extract_documents_step`,
`core.events.extraction.page_analysis.parse_document_pages`, the existing Drive
listing and `MapIndex`, and canonical manifests/CSV writers. Content-based
employee recognition lives in `core.events.extraction.identity`; inventory,
per-page adaptation and orchestration live in `core.folder_mapping`.

Read this file before adding helpers. Logic used by multiple steps belongs in
`src/core`, not in scripts or notebooks.

| Module | Responsibility |
|---|---|
| `core.config` | Resolve operational lot identity and shared block config; explicit standalone config loader for isolated experiments |
| `core.run_manifest` | Canonical block/lot discovery, path safety, stable artifact roots and direct selection |
| `core.manifest_migration` | One-way offline migration with exact settings and delivery equivalence checks |
| `core.config_values` | Shared parsing helpers for optional scalar configuration values |
| `core.pipeline` | Canonical pipeline step ordering, selection, and shared stage orchestration |
| `core.csv_validation` | Shared required-column validation for CSV/DataFrame inputs |
| `core.paths` | Derive canonical stage directories and artifact filenames |
| `core.drive.fs_utils` | Directory and parent-directory creation |
| `core.drive.io_json` | Consistent JSON I/O |
| `core.drive.metadata` | Google Drive root metadata lookup |
| `core.drive.names` | Safe and normalized names |
| `core.drive.archive_utils` | ZIP member normalization and extraction |
| `core.drive.index` | Map/list index models and conversions |
| `core.drive.index_downloads` | Local, Drive, and ZIP-member PDF loading |
| `core.drive.text_extraction_csv` | Document manifests and document JSON paths |
| `core.pdf` | PDF text-layer and layout extraction |
| `core.parsing` | Shared text/date/event parsing primitives and calendar weekday codes |
| `core.reporting` | Stage report construction and persistence |
| `core.shift_logic` | Pair closing, datetime normalization, and shift classification |
| `core.shifts.year_columns` | Resolve explicit or data-discovered year columns for shift reports |
| `core.table_outputs` | Shared CSV plus Excel table writing for report artifacts |
| `core.tools.clean_shifts_export` | Clean per-employee shift Excel export from enriched shifts |
| `core.tools.turni_custom_counts` | Custom yearly category counts for afternoons, nights, Saturday mornings, and holiday mornings |

Do not add path defaults to individual steps. Do not duplicate JSON, ZIP,
filename, report, parser, or shift-classification helpers.

Selective block resume reuses the original `consegna.scopes.GROUPS`, canonical
paths, extraction-option builder and `STEP_ACTIONS`. Discovery searched resume,
fingerprint, checkpoint, file-selection and audit implementations before adding
`consegna.resume_plan` (audit/freshness), `resume_outputs` (derived generations)
and `resume` (orchestration). Document extraction accepts an explicit file-ID
subset while preserving all other included/excluded entries and manifests.

Output-path discovery searched existing base-output/config/path implementations
before updating `core.config`. The existing `PipelinePaths` builder remains the
shared layout owner. `base_output_dir` now selects the exact artifact root,
relative to the configuration directory when not absolute; no pipeline name is
appended and configuration loading does not query Drive.

Document OCR shares the following implementation (discovery searches completed;
existing native quality scoring and PDF line grouping reused):

| Module | Responsibility |
|---|---|
| `core.documents.ocr_options` | Validated, serializable CPU OCR settings for scripts, notebooks, services, and workers |
| `core.documents.ocr` | Tesseract dependency checks, bounded local execution, TSV-to-layout conversion |
| `core.documents.page_extraction` | Page selection and native/OCR extraction with per-page provenance |
| `core.documents.quality` | Shared native normal/vertical text selection and quality scoring |
| `core.pdf` | Shared per-page native text/layout extraction and word-to-line grouping in PDF points |

`core.documents.progress.completed_with_progress` provides completion iteration
with periodic wait logging, reused for download waits, extraction queue limits,
and final worker draining. Worker initialization reuses
`core.drive.logging_utils.setup_logging` to enable INFO logs on Windows.

Extraction scheduling discovery searched existing download, bounded-future,
cache and native-text helpers before implementation. The pipeline reuses
`core.documents.progress.completed_with_progress`, existing workers and per-page
PDF utilities. `core.documents.scheduling.document_results` owns bounded download
and extraction hand-off. `core.drive.archive_cache.ArchiveCache` provides a
thread-safe, byte-bounded archive cache, shared across download threads in a run
and reused by `core.drive.index_downloads` and standalone document workers.

Persistent task discovery searched existing SQLite/DAG, fingerprints, recovery,
atomic writers and page extraction implementations. `core.pipeline.task_graph`
and `task_store` own dependency scheduling and the SQLite journal;
`core.pipeline.fingerprints` shares content identities. The document DAG reuses
the existing page extractor, quality selection, canonical artifact writer and
logging setup. `core.documents.page_results` reconstructs canonical documents;
`task_workers` owns page checkpoints, not parser logic. `core.drive.fs_utils.atomic_output`
is shared by JSON, manifests, event CSVs and streamed source acquisition.
Completion waits now live in `core.pipeline.completion`, with the document import
retained for compatibility. See [task execution](task_execution.md) for limits and recovery.

S1 Workspace checkpoint ledger: `core.pipeline.checkpoint_plan` owns stable
work identities, transactional registration and dependency invalidation;
`checkpoint_store` owns scoped leases, pending claims, receipts and status.
`checkpoint_modes.CHECKPOINT_ACTIONS` is the migration boundary for S2/S3
adapters. The legacy OCR task journal remains unchanged on disk. See
[checkpoint contract](refactoring/CHECKPOINTS.md) and `tests/test_checkpoint_store.py`.

Blocco 1 M1–M4 classification: `events/extraction/page_relevance.py` owns
positive accounting-family evidence, `parsers/punch_regions.py` owns labelled
punch/accounting geometry, and `empty_page_evidence.py` owns native empty-region
proof. `page_evidence.analyze_page` combines them with existing structural
evidence; `validate_page` retains the final state and conflict checks. All three
engines still share `parsers/structural_rows.daily_rows`. No duplicate parser,
review policy or permanent diagnostic executable is introduced.

| Module | Responsibility |
|---|---|
| `core.drive.names.is_macos_metadata` | Shared AppleDouble / __MACOSX exclusion for Drive scans, ZIP members and local indexes |
| `core.events.extraction.workflow_header` | Recognize/decode WORKFLOW monthly headers and resolve padded month/year titles |
| `core.events.extraction.parsers.workflow_monthly` | Parse the six monthly punch columns with source coordinates and overnight exit offsets |

`ParsedEvent.day_offset` defaults to zero; page event construction applies explicit
parser offsets before chronological pairing. Native monthly headers reuse existing
`core.parsing.MONTH_WORDS`; source document text is preserved.

## Synthetic portfolio demonstration

Discovery searched demo/synthetic/reportlab/verification implementations, service
and parser paths, and demo function/class candidates before adding these modules.
The demo reuses local index building, canonical configuration/paths, JSON I/O and
the production pipeline runner; it adds no alternative processing pipeline.

| Module | Responsibility |
|---|---|
| `core.tools.portfolio_demo.fixtures` | Generate synthetic PDF and isolated local index/configuration |
| `core.tools.portfolio_demo.verification` | Compare real artifacts against fixed independent expectations and record hashes |
| `core.tools.portfolio_demo.visuals` | Render evidence cards from verified artifacts and the generated PDF |

## OCR recovery and checkpoint publication

Discovery searched blank/empty-page detection, OCR regions, atomic writes and
retry implementations before extending the existing extraction path.
`core.documents.ocr_regions` owns conservative raster blank checks and upper-right
printed period recovery; it reuses month vocabulary and canonical line grouping.
`core.drive.fs_utils.atomic_output` owns bounded access-denied publication retries.
`core.documents.task_workers` reuses validated individual page checkpoints when a
range manifest fails, without introducing a second extraction implementation.

## Supervisione dei lotti

Discovery eseguita su checkpoint, resume, audit, runner e parser esistenti.
`core.pipeline.supervisor` riusa il runner ordinario, `consegna.resume_plan` per
audit/firme degli artefatti, il lock del task store e la selezione file_ids del
motore documenti. `supervisor_checks` contiene i controlli di qualità; il CLI
resta sottile. Vedere [supervisione](pipeline_supervision.md).
I movimenti non risolti sono segnalati da page_analysis come errori pagina,
riusando la diagnostica e gli issue del servizio di estrazione eventi.

## Riesecuzione selettiva di Extract Events

`core.events.extraction.selective_pages` riusa gli identificatori di documento,
le colonne e la pubblicazione atomica esistenti. La selezione è basata sulla
qualità della pagina pubblicata e sull'identità del documento; le evidenze
JSONL sono lette tramite offset. `versioning.page_parser_run` conserva la
provenienza originale delle pagine non rielaborate, senza promuovere
checkpoint vecchi alla versione corrente.

Semantic v2 reuses `core.pipeline.fingerprints`, `core.drive.io_json`,
`core.integration.catalog`, existing integration reconciliation/validation,
CSV writers and midnight/shift engines. Shared implementation is under
`core.semantic`; legacy engine logic is not duplicated. See
[Semantic Pipeline v2](semantic_pipeline_v2.md).

Semantic progress: `core.pipeline.progress.progress_operation` is the shared
heartbeat/outcome context for long synchronous work (including blocking I/O).
`core.pipeline.completion.track_progress` reuses it for measurable iterators;
`completed_with_progress` remains the shared worker-future waiting helper.

Run diagnostics reuses `select_lots`, semantic generation receipts,
`current_parsed`, `effective_inputs_match` and `gap_summary.totals`.
`semantic/run_diagnostic_data.py` reads compact immutable stage files and
compares physical-page/event identities; `semantic/run_diagnostic.py`
orchestrates scope, freshness and report publication. It does not duplicate
gap classification or delivery policy. See [run diagnostics](run_diagnostics.md)
and `tests/test_run_diagnostic.py`.


Review admission: `core.integration.review_policy.review_policies` reconciles
manual page decisions for Generate Review, Validate and Ingest (CSV and JSON
observations). It reuses page_revisions, catalogue state definitions and shared
progress logging. `materialization_allowed` separates admission from retention
of already accepted additions; semantic validation still protects parser values.
Discovery searched existing authorization/policy helpers before adding this module.


AI anchor admission reuses `core.integration.contract.require_anchor` and the
existing batch canonicalization/validation. `submission_session` makes the
anchored contract mandatory for AI regardless of caller; no duplicate CLI
validator or spatial implementation is introduced. Human operator admission
remains explicit through origin=manual_integration.


Stale spatial evidence: `core.integration.spatial_reconciliation.spatial_reconciler`
is shared by additive integration and documentary observation reconciliation.
It assesses PDF identity and coordinate frame separately from parser semantics,
and caches verified layout hashes per page/pass. It reuses semantic.anchors.geometry.
`core.semantic.merge.effective_inputs_match` is the versioned freshness predicate
used by downstream consumers and Inspector; it avoids importing filtering logic
into Inspector. Existing dependency propagation, progress contexts and generation
publication are reused. Discovery searched reconciliation/spatial helpers and
versioned generation checks before introducing these shared functions.

## Sparse observations and explicit event revisions

Portable single-package review reuses `review.export_pages`, source PDF digest
checks, lot discovery, `service.submit`, observation adapters and report writers.
`review_page_identity` owns physical-page deduplication and ignores only PDF
export IDs/metadata when comparing exports. `review_package` streams one ZIP;
`review_receive` distributes readings to canonical lot assignments without
approving revisions. Discovery searched review, generation, duplicate, parser,
runtime and helper implementations before adding these modules. The CLI
`prepare`/`receive` dispatch stays thin in `simple_review_cli` and `review.py`.

The OpenAI CPU benchmark reuses `observation_adapters.adapt_page`,
`observation_contract.normalize_observation`, atomic JSON publication,
fingerprints and shared progress/logging. `benchmark_input` reads official
existing ZIP manifests; `benchmark_drive` acquires read-only Colab inputs;
`openai_benchmark` checkpoints inference independently of approval;
`benchmark_comparison` compares prior AI integrations without claiming gold
accuracy. `benchmark_notebook` embeds these same modules into the dedicated
Colab artifact. Discovery searched benchmark, inference, adapters and runtime
implementations before adding these modules. See `docs/openai_benchmark.md`.

Discovery searched observation, adapter, reconciliation, provenance and revision
implementations under src/docs before adding helpers. `observation_contract` and
`observation_adapters` normalize public readings; `observation_matching` reuses
shared anchors and spatial reconciliation. `revision_values`, `revision_engine`
and `revision_integrity` own attribute provenance, replay and global conflicts.
`entity_revisions` shares the submission lease, review policy, merge preflight
and progress context across CLI and Inspector API. `revision_admission` protects
accepted revisions from conflicting legacy CSV additions. Parsed documents,
atomic history storage and verified canonical publication remain shared.


Deferred Inspector publication: discovery searched preview/materialization and
revision helpers before implementation. `core.semantic.review_preview` reuses
page reconciliation and the shared `merge_page` replay, reads no other document
and writes no artifacts. `core.semantic.inspection` exposes it as unpublished
`preview`; canonical effective freshness rules remain unchanged. Revision saves
append history only; explicit `/api/merge` reuses `merge_integrations` and its
progress heartbeat, publication lease and integrity checks.

OpenAI Batch: discovery reused request_settings, request_identity, request_body and observation_payload from openai_benchmark. openai_batch_plan owns durable plans and bounded JSONL; openai_batch_remote owns Files/Batch transport and uncertain-send recovery; openai_batch_results validates custom_id and publishes v2 readings; openai_batch coordinates progress and bounded waves. Existing page identity, run leases and atomic output remain shared. No approved revisions are written.

M0.5 extraction resume: `documents/versioning.py` separates schema/checkpoint
contracts from OCR implementation provenance and validates existing publications.
`documents/checkpoint_history.py` discovers source-bound legacy directories and
explicit generation identities via the existing `pipeline/task_store.py` journal.
Page-level provenance stays with the original checkpoint, while the assembly
records its own options. The existing backup directory retains replaced JSONs.
Regression tests: `tests/test_extraction_resume_compatibility.py`.

M1 OCR profiling: `documents/ocr_profile.py` captures per-page/per-call timings
independent of artifact contracts; `documents/ocr_metrics.py` shares resource
sampling and aggregation between the benchmark and operational extraction.
`documents/ocr_profile_io.py` publishes optional diagnostic sidecars only for
executed ranges, never as checkpoint inputs. Existing benchmark storage is
unchanged. Regression tests: `tests/test_document_ocr.py`, `tests/test_benchmark.py`.

M0 benchmark scope: `tools/benchmark_scope.py` plans disjoint selected ranges
and overlays fresh production page checkpoints on frozen document context.
`tools/benchmark_extraction.py` uses the ordinary range worker and keeps all
experiments outside operational runs. Context and execution counts are separate;
comparison reports flag unequal work scopes. Tests: `tests/test_benchmark_scope.py`.

M4 runtime tuning: `documents/ocr_options.py` owns shared runtime settings and
CPU-budget logging; `documents/rapid_ocr.py` retains a single timeout-bounded
session per extraction worker and configuration, with configurable ONNX
inter-op threads and lossless PNG compression. Benchmark reports persist the
requested runtime budget; operational cache keys are unaffected.

M2 orientation: `documents/ocr_orientation.py` ranks sideways candidates with
cheap raster evidence; `documents/ocr.py` reuses production recognition and
the legacy preview fallback. The full-pass evidence remains in `ocr_structure`;
no alternate OCR engine or parser is introduced.

M3 regional recovery: `documents/ocr_region_policy.py` supplies conservative ink
checks to the existing `ocr_table` and `movement_cells` retry paths. Exact
same-page crop reuse stays in `ocr.py`, and skip counters in `ocr_profile` /
`ocr_metrics` distinguish avoided work from actual inference calls.

M5 comparison: `tools/benchmark_quality.py` attributes only unambiguous labelled
event errors, while `benchmark_comparison.py` aggregates layout/parser verdicts,
residual gaps, and explicitly scoped timing results. Existing immutable
experiment receipts are not modified; comparison identity includes the metric version.


Verified calendar-only AI derivations use
`integration/calendar_source_lineage.py`. The current payload carries the
exact immutable predecessor in `metadata.verified_calendar_lineage`;
Workspace admission requires the predecessor source ID and payload to be
recorded for the same lot and page. Only missing event day/date may be filled.
Unchanged normalized readings retain their predecessor observation identities
through direct AI materialization, preserving matching event IDs and accepted
manual revisions when their entity is otherwise unchanged. Changed readings
retain new identities. Ordinary AI review payloads are unchanged; no global
reprojection or OCR/review rerun is required. Test:
`tests/test_calendar_source_lineage.py`. Semantic and source compatibility
checks remain mandatory before activating a derived reading.

Extract Resume can adopt historical OCR after a Drive metadata-only revision
or a lot-directory relocation. Adoption requires a completed Collect receipt
for the exact current inventory assignment, matching source SHA-256, unchanged
document source identity, a complete layout and a matching assembled-artifact
journal digest (including the same relative document path if relocated).
The OCR JSON is left byte-identical; the Extract receipt records the current
source_revision separately from artifact_source_revision. Missing or changed
bytes and mismatched journal records are not treated as compatible.
Regression: tests/test_extract_offline.py metadata-only revision and relocation.

A lot may explicitly retain an otherwise absent Drive PDF with the operator-
approved scan/retained-local-sources.json registry (schema
nursind.retained_local_sources.v1). The retained entry keeps the original file
identity and is bound to the exact local PDF SHA-256 using retained:<sha256>.
Scan reports it separately, live included/filtered entries take precedence,
and Collect/Extract never call Drive to recover a missing retained object.
The existing OCR receipt can be rebound without modifying its bytes.
Regression: tests/test_retained_sources.py.

Attendance recovery proposals use `workspace/attendance_preview.py` and the
`src/scripts/preview_attendance.py` CLI. They reuse frozen canonical parsing,
Effective composition and immutable Medium receipts; monthly inventory and 12h
pairing are diagnostics only. `workspace/attendance_review.py` stages an exact
page in the existing `page_reprocess_review` / derived admission / rollback
workflow without OCR or automatic approval. Discovery uses a separate
revision/policy journal and excludes usable native text. Scope, pending gates
and commands: `docs/attendance_recovery_plan.md`; regressions:
`tests/test_attendance_*.py`. Operational pairing and delivery writers are unchanged.
