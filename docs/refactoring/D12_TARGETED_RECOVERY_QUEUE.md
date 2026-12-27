# Analyze Documents: targeted recovery queue, read-only census

Persistent diagnostic SQLite index records old D11 token receipts, strict/default geometry
receipts and all general request recovery receipts. Files are indexed by exact content SHA
and verified internal checksums; unchanged stat avoids repeated expensive decoding at census
time. Before any future OCR admission, re-open the exact prior receipt SHA and verify current
raw source, layout and predecessor. Overlap or changed lineage is HOLD, never proof of absence.
Refreshing receipt files invalidates cached queue estimates atomically; the receipt index remains
persistent. The queue is a diagnostic scheduling aid, not a way to publish or run OCR.

A fixed inventory of trace-complete pages is captured per block. Initial trace output and the
used evidence hashes are verified; processing is by short read-only batches (200 pages), and
cached pages are incremental within an unchanged analysis job and receipt index. For plausible
candidate rows, exact current READY digest, Effective word anchor, explicit E/U or a strong
known column lane, printed date and physical ROI prior checks gate the queue. A possible existing
tuple is HOLD even if the physical anchor is missing. This is intentionally conservative about
repeat occurrences. Native, weakly bound or unproven rotation cannot authorize a fresh ROI read.
No-token lanes are counted separately as unverified, not queued for OCR. Date role confirmations
are not missing timbrature. The high-yield **default** set is priority 0/1 only; medium priorities
3/4 are evidence-seeking separately, not blanket recovery.

PowerShell:
```powershell
.venv/Scripts/python src/scripts/plan_targeted_recovery.py --runs-root runs --out runs/diagnostics/adaptive-coverage-20261226/d12-targeted-queue/census
```
Optional --block 'Blocco 1' or --block 'Blocco 2-input'; --max-pages for a bounded diagnostic
sample. No OCR execution option. Reports show examined pages and snapshot completed pages;
partial enumeration must not be presented as complete. While another analysis is running, rerun
the same output to enumerate new trace-complete pages. A later exact current revision/predecessor
admission is required, not assumed from the queue estimate.

Stop rule: if no priority 0/1 candidates survive, do not broaden to blank slots or generic
ambiguous tokens merely to generate work. If priority 0/1 candidates remain, independently
inspect a bounded diverse sample against the source before any further OCR; only expand if
the sample demonstrates positive net-new physical clock yield, not merely changed text.
