# Persistent document tasks

The ordinary `extract_documents` command now uses a local task DAG. No server,
queue service or new package is required. Existing CLI commands and the canonical
`text_layout_v1` document/manifest contracts remain available.

```text
acquire immutable source snapshot (IO)
  -> inspect PDF (CPU)
     -> extract page range A (CPU) --+
     -> extract page range B (CPU) --+-> assemble canonical document (CPU)
     -> extract page range C (CPU) --+
```

The coordinator expands a document's graph after inspection. Small documents use
one range; large documents use multiple ranges. All ranges and documents share
one extraction process pool. There are no per-document nested process pools.
Inspection and publication get priority; page ranges from different documents are
interleaved. Parsing still runs on complete reconstructed documents, preserving
parser selection and neighboring-page attendance-period recovery.

## Settings

Under `steps.extract_documents`:

```json
{
  "task_engine": true,
  "download_workers": 4,
  "extract_workers": 2,
  "max_in_flight": 4,
  "page_parallel_threshold": 32,
  "page_batch_size": 16
}
```

`task_engine` defaults to true. The range threshold defaults to 32 pages and the
batch size to 16. At or above the threshold, ranges are distributed across the
shared CPU pool. Otherwise a single range covers the document. More than one CPU
worker is needed to process ranges simultaneously; the ordinary pipeline retains
its conservative default of one CPU worker. The example is a starting point for
measurement, not a hardware-specific optimum.

At most `download_workers + min(extract_workers, max_in_flight)` documents
are active, including queued acquisitions and documents already being extracted.
Actual concurrent downloads remain bounded by `download_workers`; CPU tasks
are bounded by `min(extract_workers, max_in_flight)`. The additional active
window keeps extraction workers fed while downloads proceed independently.
Source snapshots and page results travel
between workers as paths, not complete PDF byte buffers. These limits and the OCR
pixel limit are resource controls, not an enforced total RAM budget. Assembly
and the downstream parser still load a complete document's layout into memory.

For scan-heavy runs on a 4-core CPU, a starting configuration is
`download_workers: 4`, `extract_workers: 4`, `max_in_flight: 8`,
`page_parallel_threshold: 8`, `page_batch_size: 4`. Compare against two CPU
workers if memory or disk pressure is high; smaller ranges also incur more PDF
openings and checkpoint coordination. Do not change OCR parameters just to
improve throughput.

The coordinator logs elapsed wall time for each executed acquisition,
inspection, page-range and assembly task (including dispatch/collection
overhead), alongside the counts of newly executed and reused pages. These are
diagnostic timings, not CPU time. Cache validation is deferred until the
corresponding resource has a free slot, avoiding repeated hashing of waiting
tasks. These scheduling changes do not alter the extraction fingerprint or
invalidate existing page checkpoints.

`task_engine: false` keeps the bounded legacy document-level executor. Its skip
rules and byte-buffer behavior remain the legacy behavior described in ingestion.

## Journal, checkpoints and restart

Persistent state is in `documents/.tasks/` under the configured run output:

```text
tasks.sqlite               Task identities, dependencies, attempts, states and output hashes
coordinator.lock           OS-backed single-coordinator lock for this output directory
inspect/                   PDF inspection artifacts
pages/                     Individually checksummed page checkpoints and range manifests
sources/documents/         Snapshots retained for incomplete/failed documents
```

Workers publish page checkpoints atomically. Range manifests are updated after
each page. If a process dies between the page publication and range-manifest
update, the next attempt can still discover the valid page checkpoint. A partial
range retries failed or corrupt pages and reuses healthy pages. Changing the
range size does not require repeating those healthy pages.

The coordinator alone writes SQLite. States distinguish running, completed,
partial, failed, blocked and interrupted work. After a coordinator crash, running
rows become interrupted at the next start. The OS lock prevents two coordinators
from extracting into the same output directory concurrently. This is not a lock
around unrelated standalone tools that write those same outputs.

Only completed tasks with matching dependency fingerprints and intact artifacts
are reused. Missing/corrupt range, page or canonical artifacts are rebuilt from
the earliest invalid dependency. Acquisition revalidates the source before
downstream task reuse. Local sources use SHA-256; remote sources use Drive revision
metadata and content hashes. ZIP members share the archive acquisition on disk.
A changed source with the same file ID invalidates its dependent extraction work.

## Compatibility policy (M0.5)

Extraction implementation signatures are **provenance**, not cache keys.
Canonical documents keep the existing `text_layout_v1` schema. Independent
page checkpoints use the explicit `page_record_v1` contract. A compatible task
namespace is keyed by source file ID, PDF SHA-256, checkpoint contract and
an optional explicit refresh generation. Code changes, model/engine choices,
OCR options (including DPI, GPU, threads), logging, profiling, worker counts,
and scheduling never by themselves invalidate successful extraction.

Completed task artifacts require their existing journal digest and a matching
source revision/hash. Historical indexed pre-journal `text_layout_v1` documents
with readable layouts and no reported errors are retained on their recorded
source association: their historical revision/configuration cannot be certified.
A source change with a verifiable different SHA-256/revision, an incompatible
contract, corruption or extraction errors requires recovery. A successful
fallback reading is not itself a failure.

Each newly processed page stores `ocr_provenance` (implementation signature, OCR
configuration and native selection thresholds). Reused pages keep the provenance
of their original reading. For legacy checkpoint imports the old signature is
recorded when known; unavailable configuration is explicitly null.
`assembly_provenance` describes the assembly's current settings, **not** the
implementation that processed all pages in a mixed document.

Existing legacy page directories are discovered from previous canonical
signatures and from old journal dependencies where the acquisition, inspection
and range result demonstrably refer to the same source. The directory hash
is verified when its old signature is known; journal-derived locations require the
source binding above. Individual checkpoint checksums are always verified. If an old
opaque directory has no provable source binding (for example an interrupted
first-ever range without any result or known signature), its contents are
left untouched rather than guessed. Recovery may need to extract that page.
New journal entries persist explicit task identities, even before execution,
so a future interrupted first range remains recoverable.

Normal task-engine runs retry missing, failed or partial work and keep
compatible native, blank and OCR pages across OCR updates. A canonical document
published before its index/CSV checkpoint can be adopted using its journal
receipt. Superseded canonical files are retained in the existing
`.backups/documents/<sha256>/` location; task-engine finalization does not
prune orphaned document JSON files. Integration/AI history is not modified.

### Explicit retroactive refresh

Use the existing per-lot `steps.extract_documents` configuration. To refresh
only selected documents, combine their exact Scan file IDs with the explicit
force flag:

```json
{
  "file_ids": ["SOURCE_FILE_ID"],
  "reprocess_included": true
}
```

`file_ids` alone limits scope without forcing healthy documents. The flag
`reprocess_excluded` forces selected excluded documents, not healthy included
ones. For a page-specific refresh using the persistent executor:

```json
{
  "reprocess_pages": {"SOURCE_FILE_ID": [2, 5]}
}
```

Page numbers are 1-based original PDF page numbers. This scope starts a new
checkpoint generation, reuses unselected valid checkpoints and processes
selected pages plus missing/failed checkpoints. For a complete historical document without usable unselected checkpoints,
page refresh is refused rather than silently expanding the requested scope.
Select the entire document explicitly if you want to rebuild those checkpoints. Do not combine
`reprocess_pages` with whole-document force flags. Remove explicit refresh
settings after the intended invocation; leaving them enabled asks for a new
refresh on each invocation. A normal run resumes an interrupted explicit
generation using the same journal identity. Existing source and integration
identities remain unchanged. The V2 CLI prints aggregate extraction counts and
the report path; `--json` returns the structured outcomes. Exit code 2
indicates partial/interrupted extraction (usable pages may still be published);
an interrupted extraction stops subsequent stages and lots.

Local complete document snapshots are removed after publication (the original
local PDF remains available); verified remote document snapshots are retained
for future incremental extraction. Shared downloaded remote files/archives are
removed after IO workers drain. Incomplete snapshots,
page checkpoints and journal rows remain intentionally for recovery; they are
persistent artifacts, not temporary pilots. There is no automatic retention policy
for old checkpoint generations yet.

## Compatibility and completeness

Original page numbers, line identifiers, coordinates, blank pages and page errors
survive reconstruction. Native normal/vertical selection remains document-wide:
range workers retain both candidates and assembly makes the final choice. For
native-only extraction this can do extra vertical-candidate work in exchange for
parallelism and compatibility; benchmark it on representative PDFs.

The canonical extraction metadata adds source/configuration fingerprints and
`completeness: complete|partial`. Processing success does not certify OCR accuracy.
Partial document issues propagate into the ordinary event report as
`error_extraction`, retaining any usable events. Failed documents also make the
extraction report a warning rather than appearing as an unqualified successful run.

The task engine is currently integrated with extraction only. Pipeline stages
remain ordered; it does not yet stream document parsing, reconcile employee groups
before input closure, or automatically invalidate downstream count artifacts.
Those extensions can reuse the journal and DAG executor without changing parsers.

## Verification

Il ledger Workspace di S1 è descritto in
[Checkpoint e ripresa](refactoring/CHECKPOINTS.md). Il diario OCR storico
rimane in uso fino alla migrazione S2.

For migrated lots, use the canonical V2 runner:

```powershell
python src/scripts/run_pipeline.py --run "runs/Blocco 1" --resume --dry-run --json
python src/scripts/run_pipeline.py --run "runs/Blocco 1" --resume
```

The V2 runner does not use the historical `Ripresa selettiva/` or `.pipeline-resume/` state. The original task journal and document checkpoints remain valid. See [V2 supervision](pipeline_supervision.md) for reuse limits. Do not remove historical reports without review.

Focused tests exercise graph dependency invalidation, cycle detection, independent
failures, exclusive output locking, atomic publication, partial page recovery,
remote revision checks, and real spawned process extraction of one PDF across
multiple workers. They compare native text/layout with the legacy path and verify
source changes, OCR configuration compatibility, selective refresh and missing-output reconstruction.
