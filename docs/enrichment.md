# Shift Enrichment

```powershell
.\.venv\Scripts\python.exe src\scripts\enrich_shifts.py --run "runs/Blocco 2-input"
```

Reads `shifts/*.pairs.csv`, fixes overnight exits, computes duration, and
assigns holiday/time-of-day classifications. Settings come from
`steps.enrich_shifts` in the block `config.json`.

Implementation: `core.shifts.enrichment` and `core.shift_logic`.
