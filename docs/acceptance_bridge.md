# Acceptance bridge (Astra frozen revision 3505)

The bridge is proposal-only and does not change the Workspace, delivery states, parser or visual detector. It seals candidates independently of gold; the candidate command **cannot read annotation labels**. The sealed baseline/manifest, candidate packet and independent gold packet are separate artifacts. No claim of exhaustive coverage is made by this bridge.

## Candidate seal (after all producer journals complete)

```powershell
.venv\Scripts\python.exe src/scripts/acceptance_bridge.py candidate --manifest runs/diagnostics/astra-coverage-acceptance-20261227/freeze-v2/manifest.json --baseline runs/diagnostics/astra-coverage-acceptance-20261227/freeze-v2/baseline-sealed.json --workspace runs/.workspace.sqlite --sources runs/sources --visual runs/diagnostics/visual-coverage-v1-rev3505/all.sqlite --replay runs/diagnostics/global-parser-replay/b1.sqlite --replay runs/diagnostics/global-parser-replay/b2.sqlite --obligations runs/diagnostics/coverage-obligations-v1/full.sqlite --out runs/diagnostics/astra-coverage-acceptance-20261227/freeze-v2/candidate-sealed.json
```

The bridge verifies sealed manifest, baseline snapshot, producer schema/revision/policies and snapshot counts, per-page detail digests, exact source PDF and layout identities, replay receipt + simulated effective detail digests, old/new replay delta and unchanged source rows. It does not admit the replay. A missing/held replay explicitly records `replay_status=NOT_RUN` and retains the frozen baseline events, never treating them as freshly replayed. A missing source stays NOT_RUN. The signal is SUSPECT only for explicit OPEN obligations (including a parser replay difference); HOLD/indeterminate inventory alone is not a detection. A missing obligation record is NOT_RUN. All pages have `inventory_exhaustive=false`; no false READY certification. Exact upright-layout regions are mapped back through the validated inverse right-angle transform of the PDF render (no deskew assumption); unbound regions are counted but excluded from localization. Duplicate identical candidate boxes do not earn multiple matches.

Limited diagnostic evaluations may use `--allow-partial --limit N` and a distinct output path. Never reuse that path for the full candidate packet; outputs refuse overwrite. A partial candidate never constitutes an acceptance result. The final 23-sample partial dry run found two verified replay receipts, preserved 21 pending baselines with NOT_RUN, and had no available obligation journal or verified localization frame. No annotations were consulted.

## Independent gold seal (ONLY after annotators finish, candidate policy frozen)

```powershell
.venv\Scripts\python.exe src/scripts/acceptance_bridge.py seal-gold --manifest runs/diagnostics/astra-coverage-acceptance-20261227/freeze-v2/manifest.json --annotations runs/diagnostics/astra-coverage-acceptance-20261227/freeze-v2 --sources runs/sources --annotations-finished --out runs/diagnostics/astra-coverage-acceptance-20261227/freeze-v2/visual-gold-raw-sealed.json
```

This path reads no candidate or baseline data. It consumes per-page checkpoints in `gold-a`, `gold-b`, `gold-c`, `challenge-annotation-checkpoints`, and the separately sealed `blind-gold-299-304.json`. It verifies each sample/source/page/raster receipt, receipt seal, original source PDF hash and render frame/dimensions. Missing annotations stay explicitly unknown. Contradictory claims of readability become uncertain; annotations' missing bounding boxes are preserved. No production writes or OCR. Never provide this result to a candidate developer during the benchmark.

## Adjudicate and evaluate

```powershell
.venv\Scripts\python.exe src/scripts/acceptance_bridge.py adjudicate --manifest runs/diagnostics/astra-coverage-acceptance-20261227/freeze-v2/manifest.json --baseline runs/diagnostics/astra-coverage-acceptance-20261227/freeze-v2/baseline-sealed.json --raw-gold runs/diagnostics/astra-coverage-acceptance-20261227/freeze-v2/visual-gold-raw-sealed.json --out runs/diagnostics/astra-coverage-acceptance-20261227/freeze-v2/visual-gold-adjudicated.json
.venv\Scripts\python.exe src/scripts/acceptance_bridge.py evaluate --manifest runs/diagnostics/astra-coverage-acceptance-20261227/freeze-v2/manifest.json --baseline runs/diagnostics/astra-coverage-acceptance-20261227/freeze-v2/baseline-sealed.json --predictions runs/diagnostics/astra-coverage-acceptance-20261227/freeze-v2/candidate-sealed.json --gold runs/diagnostics/astra-coverage-acceptance-20261227/freeze-v2/visual-gold-adjudicated.json --out runs/diagnostics/astra-coverage-acceptance-20261227/freeze-v2/acceptance-report.json
```

Semantic omission counts use one-to-one multiplicity of exact date/time/direction against the sealed baseline, not a set of unique times. If one of several identical values is missing, its precise physical occurrence cannot be identified from the baseline (which has no physical boxes), so physical attribution is withheld. Fully missing, distinct occurrences with independently annotated boxes can be localized. Missing or repeated indistinguishable boxes never count as physical gold. The evaluator validates a common PDF render frame/dimensions before scoring physical IoU, records pre-recovery detection and simulated replay separately, unknown labels remain unadjudicated, and every report explicitly says NOT_CERTIFIED. Default output is concise; `--json` emits the full machine-readable packet and `--verbose` enables debug logs. INFO progress heartbeats remain on stderr.
