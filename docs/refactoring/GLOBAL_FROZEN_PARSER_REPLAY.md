# Global replay of frozen OCR (shadow only)

Re-evaluate every document in both operational blocks using the installed parser, including pages currently READY and pages excluded from the delivery queue. This is diagnostic evidence, not a publication mechanism. No OCR engine, AI service, live workspace synchronization or publication is invoked.

From the repository root in a fresh PowerShell terminal:

```powershell
.\.venv\Scripts\python.exe src\scripts\replay_frozen_parser.py --output runs/diagnostics/global-parser-replay/b1.sqlite --block 'Blocco 1'
.\.venv\Scripts\python.exe src\scripts\replay_frozen_parser.py --output runs/diagnostics/global-parser-replay/b2.sqlite --block 'Blocco 2-input'
```

Run at most one process per sidecar. Each document is an atomic checkpoint. Repeat the same command to resume; `--limit 3` adds at most 3 new documents for a pilot. The identity pins canonical Workspace revision, manifest, inventory, parser code hash, replay implementation and projection/composition policy. A revision or producer change fails closed. A new snapshot requires a new output file. HOLD documents are retained with a reason; they require explicit investigation, not silent replacement. A complete inventory contains all expected pages, but a HOLD is unresolved, not evidence of coverage.

The Workspace is opened in read-only URI mode. Source page identity and content digest must agree with the canonical page, and the spatial context must hash to its exact recorded layout revision. If artifact layouts have changed, only canonical matching layouts can be replayed. A mismatch causes HOLD. The candidate is composed independently from unchanged recorded sources including manual and AI history. Original data and sources are never written.

Read progress or final report:

```powershell
.\.venv\Scripts\python.exe src\scripts\summarize_frozen_parser_replay.py runs\diagnostics\global-parser-replay\b1.sqlite runs\diagnostics\global-parser-replay\b2.sqlite
```

Schema: `meta(key,value)` contains `identity` and `run` JSON. `documents(lot,doc,status,pages,receipt,candidate,details,seconds)` stores compressed JSON (zlib, UTF-8) for each successful document and a reason for HOLD. Each receipt contains page_refs, source hashes and layout revisions, old parser-run version, literal READY event multiset deltas, stable IDs and semantic attributes, before/after gap hashes and page states, delivery flags, source IDs, old/new AI coverage and detail fingerprints. Candidate and detail records preserve the actual parser and effective outputs for audit. Event ID/provenance differences alone are not new or lost timbrature; use literal multiset deltas, then exact spatial/source association. Review any lost occurrence, coverage regression, source-bearing effective identity or semantic change, and HOLD separately before admission. Do not equate complete replay or an unchanged parser output with visual completeness.
