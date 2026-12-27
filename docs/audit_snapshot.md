# Temporary exact-revision audit snapshot

Only when a long diagnostic census blocks later verified changes to the live
Workspace. Stop the exact existing census and verify no writer owns its
journal. Keep visual/replay/Analyze inputs and historical local OCR receipts
unchanged until all frozen analysis finishes. Never execute OCR or operations
from this historical snapshot; it supports proposal-only census/audit.

For rev3505, from project root, after exclusive stop confirmation:

```powershell
.venv\Scripts\python.exe src/scripts/create_audit_snapshot.py --revision 3505 --seal-id 6542458eba5cf6364448713cfa626bf44e15b43dd53da319405034e2c05735d6 --exclusive-confirmed
```

Creates new `runs/.audit-snapshot-rev3505`; refuses existing destination,
revision/seal mismatch, non-exact paths, or insufficient remaining disk
reserve (20GiB beyond input DB sizes). Pinned read-only SQLite online backups
of Workspace and geometry, quick_check, exact page/document/candidate counts,
schema fingerprints and deterministic raw-row samples first/last of both
blocks, whole metadata equality and live recheck. This is not a full row-by-row
SHA census. The SQLite backup API preserves the pinned transaction's exact
database content. Frozen source tree only (no Git, pycache, PDFs or venv);
every included file hash compared, independent process imports frozen
modules and verifies all producer/consumer policies. Two NTFS junctions
point to existing diagnostic/source roots without copying PDFs. Verifies
same 9952 original indexed receipt paths.

Use only when `snapshot-seal.json` exists with READY status. An interrupted or
failed backup leaves the new directory in place and no READY seal; do not
overwrite or use it. If files/code change after seal, fail closed. Keep
original paths and existing venv. Do not mix frozen and live modules.

Resume existing obligations journal:

```powershell
.venv\Scripts\python.exe runs/.audit-snapshot-rev3505/frozen-code/src/scripts/coverage_obligations_fast.py --runs runs/.audit-snapshot-rev3505 --revision 3505 --out runs/diagnostics/coverage-obligations-v1/full.sqlite --seal-id 6542458eba5cf6364448713cfa626bf44e15b43dd53da319405034e2c05735d6 --visual runs/diagnostics/visual-coverage-v1-rev3505/all.sqlite --replay runs/diagnostics/global-parser-replay/b1.sqlite --replay runs/diagnostics/global-parser-replay/b2.sqlite --verify-pages 8 --exclusive-confirmed
```

Wait for original seal equality, prior paths reuse and parity gate before
changing live Workspace or live parser. No new local OCR receipt or producer
journal refresh during frozen analysis.

After complete obligations, run the existing audit command with its
**frozen** script `runs/.audit-snapshot-rev3505/frozen-code/src/scripts/pipeline_audit.py`,
`--workspace runs/.audit-snapshot-rev3505/.workspace.sqlite`,
`--geometry runs/.audit-snapshot-rev3505/.geometry-gaps.sqlite`, unchanged
original datasets/visual/replay/obligations and audit output journal; use
`--scope global`. `_bootstrap` inserts its own frozen src first; for an explicit
isolated import environment set PYTHONPATH to the frozen src and
PYTHONDONTWRITEBYTECODE=1, launch using original venv. Do not edit frozen files.

The snapshot is temporary. Do not remove it before the complete census,
audit and verified final comparison. Cleanup is a separate explicit
operation: verify absolute micro-root and remove the two junctions
nonrecursively *first*, checking the original target roots remain intact;
never recursively delete a path through a junction. The helper does not
perform any deletion.
