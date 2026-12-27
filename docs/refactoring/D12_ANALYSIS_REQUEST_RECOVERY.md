# Analyze Documents: general regional request recovery

`core.workspace.analysis_request_recovery.run_bounded()` consumes exact initial analysis iteration
requests and derives atomic work for traced standalone OCR policy candidates and expected no-token
lanes. It verifies the iteration input/output and evidence hashes, current frozen layout, Effective,
Parsed, READY and source predecessor. Aggregated lane search is NOT an OCR crop; each candidate
uses its exact own physical word bbox. No-token cells require a bound date/row/lane, no word
intersection and local glyph-like ink inside the **exact unpadded** crop; no-glyph evidence does not
prove physical absence. Larger missing-row reconstruction is intentionally not an automatic crop.
Native, degraded, qualified, weak, occupied and unvalidated high-confidence cases remain HOLD or
parser-only recheck. Low-confidence temporal/numeric words are prioritized; other words are held.

A local `CellReader` is reused for raw/contrast; explicit E/U in both variants is needed for an event
hypothesis, a unique date must be bound, and all hypotheses need independent physical proof.
Every recovery receipt stores exact request/candidate/search and expected gap identity, normalized
and physical bbox, source/layout/predecessor, raw readings, ink/rotation proof, and checksum.
No live database, parser, Extract, or publication changes. Old D11 per-token checkpoint overlaps
and current exact/overlapping prior ROI receipts are held/reused, not reread.

`iter_request_recovery_receipts(*, block, runs_root, revision)` returns normalized receipt views that
can be combined with the existing historical geometry adapter; downstream rechecks the exact
page/predecessor. No gap closure from OCR consensus.

Example preflight (no OCR/write), replace analysis job with the currently completed/paused block job:
```powershell
.venv/Scripts/python src/scripts/recover_analysis_requests.py --workspace runs/.workspace.sqlite --analysis-db runs/diagnostics/analyze-documents/blocco-1/analysis.sqlite --block 'Blocco 1' --job-id REPLACE_JOB_ID --max-pages 20 --max-new 30 --max-seconds 120
```
For B2 use `blocco-2-input` and block `Blocco 2-input`. Append `--execute` for explicitly approved
bounded local OCR. `--page-offset` splits page inventory; `--focus ink` runs only small no-token
checks, `--focus token` only candidate token reread. Budget and prior receipt checks apply to both.
Use one process per block; a revision drift aborts current report but retains exact completed
receipts. Current historical token lookup scans the existing checkpoint files once per bounded run;
a reusable indexed cache would be the next performance increment, not a reason to repeat OCR.
