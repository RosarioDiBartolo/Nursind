# D12 orientation-bound four-cell pilot

Only the four preselected historical omitted-zero malformed-clock cells, exact old source and
Effective hash plus orientation evidence, are eligible. No operational output or automatic events.
Default invocation preflights; append `--execute` for two local OCR reads per region (300 dpi raw,
450 dpi contrast), one shared engine, only after approval. An explicit identical E/U and clock
in both variants is needed even for a hypothesis; every hypothesis remains visually unapproved.
Run in repository root, PowerShell.

```powershell
.venv/Scripts/python src/scripts/recover_orientation_pilot.py --workspace runs/.workspace.sqlite --revision 3363 --cache runs/.geometry-gaps.sqlite --cache-sha bbb08e1e3be6c8cd5cf6370ff4816542b9f94fc14be5611b2f08a1e7493f4444 --census runs/diagnostics/expected-punch-full-census-20261226/rev3359/census.sqlite --census-sha fad36a06f8a111a396b3cba787b59e3d8bcca41cadb1f699b69984e0a696ca07 --triage runs/diagnostics/expected-punch-full-census-20261226/rev3359/high-confidence-target-triage.json --triage-sha 155bf53fba46e578e5ef5e4e8bfb779c021aae08cb8ea273f74fc9f325dd83ae --selection runs/diagnostics/adaptive-coverage-20261226/d12-orientation-proof/high-rotation-selection.json --selection-sha 8324062d09401c42f275242b99ff769197da36f4955f9cd2957ad953fbdab8bc --old-batch runs/diagnostics/adaptive-coverage-20261226/d12-orientation-proof/high-rotation-proof-roi-readonly-v2.json --old-sha 61aec8e62444203d8d73dcc06ab935cefb336f3f96c988e031c65475733004bc --out runs/diagnostics/adaptive-coverage-20261226/d12-orientation-proof/local-pilot
```

If current revision advances, use fresh exact current cache SHA and revision; original batch,
selection, census and triage remain sealed. Every intervening journal revision must have an identified
lot; changed lots are excluded conservatively. All remaining tasks must have identical Effective
payload, exact source/layout proof and reconstructed candidate, and where a previous execution
plan exists exact predecessor (Parsed, source records, READY, lot manifest) is required.
Per-revision immutable plans and stable region checkpoints ensure exact successful outcomes are
reused; a revision drift after a complete local read retains the immutable receipt but prohibits
a current report until rebind. A new task or different prior lineage cannot be introduced into the
existing output. No automatic CLI mode is provided for the larger 490 candidate upper bound.
