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

Extraction fingerprints include semantic extraction code, relevant options,
Python extraction library versions, the Tesseract binary and discoverable language
data. Nonstandard OCR data paths must be exposed through `TESSDATA_PREFIX` for
language-data changes to be detected. Event-parser-only changes do not invalidate
extraction; parser task versioning is not yet part of this executor.

Old included documents without task fingerprints are re-extracted once. Complete
unchanged local documents can be skipped before worker startup. Remote included
documents are checked against Drive before reuse. Partial and excluded documents
are reconsidered on a normal task-engine run. Explicit reprocessing flags force
a fresh extraction generation, bypassing page reuse for the selected documents.

Complete document snapshots are removed after publication. Shared downloaded
remote files/archives are removed after IO workers drain. Incomplete snapshots,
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

For a selective rerun of the original Blocco 1 lots:

```powershell
.\.venv\Scripts\python.exe src\scripts\riprendi_blocco.py --blocco "runs/Blocco 1" --plan-only
.\.venv\Scripts\python.exe src\scripts\riprendi_blocco.py --blocco "runs/Blocco 1" --extract-workers 2
```

This uses the existing local scan scope (it does not discover newly added remote
files when a valid scan index exists). Only missing, invalid or partial canonical
documents enter extraction; usable documents are reused even if they predate the
task journal. Failed recovery retains the prior usable document and is reported.
Other steps run when their outputs are missing, older than inputs/implementation,
or changed since the last selective run. Checkpoints and a global report are
under `Ripresa selettiva/`; per-lot state and previous derived generations are
under `.pipeline-resume/`. Warnings about unresolved pages remain explicit.
This command runs the ordinary pipeline, not final cross-lot delivery creation.

Focused tests exercise graph dependency invalidation, cycle detection, independent
failures, exclusive output locking, atomic publication, partial page recovery,
remote revision checks, and real spawned process extraction of one PDF across
multiple workers. They compare native text/layout with the legacy path and verify
source/configuration changes and missing-output reconstruction.
