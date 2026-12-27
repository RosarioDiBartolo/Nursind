# B1 incremental high-value census

No OCR execution option. This planner **does not re-enumerate the previously captured
10,455 B1 pages**: the archived report, first immutable iteration1 rowids and exact
candidate record count establish the boundary. All later trace-completed pages are a
fixed snapshot inventory. Only candidate records are examined initially. Blank axes,
no-token searches, other text and medium/uncertain candidates never become actionable
work. Bound chronological row/date, explicit E/U or strong known lane, current
Effective token/READY tuple and exact historical receipt overlap gate the high-value
shortlist. Only survivors decode full search/trace and verify current source/layout,
Parsed/Effective/source/READY predecessor and unique canonical atomic request.

Separate queues:
- `DIRECT_KNOWN_ROTATION_PENDING_CROP_PREFLIGHT`: exact temporal-role candidate
  and known orientation, still needs exact local crop/source/physical evidence.
- `HOLD_ROTATION_UNPROVEN`: otherwise strong candidate with unknown orientation;
  bounded independent source coordinate proof required, never automatic 0.
- Existing or uncertain associations remain HOLD; no gap closes from this scan.

Persistent diagnostic per-page cache binds exact initial trace output hash, page SHA,
predecessor and relevant source-page prior receipt witness. Unchanged pages are reused
incrementally; newly indexed receipts invalidate only matching cached page witness.
A workspace revision drift fails closed; changed revision clears only this diagnostic
incremental queue, not the historical receipt index. Existing old snapshot remains
sealed. When no strong candidates survive, stop rather than broadening to arbitrary
blank axes or medium text. A nonzero surviving queue is a bounded visual/source-proof
cohort, not automatic OCR or new events.

After all current local OCR/reconciliation completes, run:
```powershell
.venv/Scripts/python src/scripts/plan_incremental_high.py --runs-root runs --receipt-index runs/diagnostics/adaptive-coverage-20261226/d12-targeted-queue/census/queue.sqlite --out runs/diagnostics/adaptive-coverage-20261226/d12-incremental-high/final --old-report runs/diagnostics/adaptive-coverage-20261226/d12-targeted-queue/census/blocco-1-report-rev3381-10455-upper.json --job-id aa5a3bd2a63c4c14a27ec6ec19848442 --refresh-receipts
```
For a bounded read-only sample add --max-pages 20 and omit --refresh-receipts. No
operational data, parser, Extract, or publication changes.
