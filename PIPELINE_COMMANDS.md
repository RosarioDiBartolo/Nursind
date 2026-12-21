# Pipeline Commands

## Collect original PDFs without OCR or parsing

```powershell
$run = "runs/Blocco 2-input"
python src/scripts/run_pipeline.py --run $run --through collect_pdfs --dry-run
python src/scripts/run_pipeline.py --run $run --through collect_pdfs
python src/scripts/run_pipeline.py --run $run --lot LATINA --steps collect_pdfs
python src/scripts/run_pipeline.py --run $run --lot LATINA --steps collect_pdfs --verify
```

The first range ends after Scan and Collect. Repeat it after interruption.
Collect alone requires a complete inventory for the configured Drive root.
Resume trusts confirmed receipts. Verify checks them locally, then repairs
missing or corrupt PDFs and retries failed assignments after operator fixes.
For a source revision conflict, run the range with `--refresh` to refresh Scan.
Direct Extract remains available. The [ingestion guide](docs/ingestion.md)
describes the reports, download settings and exit codes.

## Extract from collected PDFs offline

After Collect has finished on the selected lot, with the OCR models already installed locally, run

```powershell
python src/scripts/run_pipeline.py --run $run --lot LATINA --steps extract_documents --offline
python src/scripts/run_pipeline.py --run $run --lot LATINA --steps extract_documents --offline --verify
```

Omit `--lot LATINA` for the whole block. Use a single writer per lot.
The first command resumes pending work. The second also checks completed assignments.
Read [offline extraction and repair](docs/ingestion.md#offline-extraction) for partial results.

## Pipeline and review

Canonical Python scripts, from the repository root:

```powershell
$run = "runs/Blocco 2-input"
$lot = "LATINA"

python src/scripts/scan.py --run $run --lot $lot
python src/scripts/extract_documents.py --run $run --lot $lot
python src/scripts/parse_documents.py --run $run --lot $lot

# Direct AI review: observations -> effective, then continue from filter_events.
python src/scripts/review.py apply "observations.json" --package "runs/review-blocco-2.zip" --run $run
# For an isolated trial, add: --out-run "runs/ai-review-pilot"

# Previous distributed review workflow (still available):
python src/scripts/review.py generate --run $run --lot $lot
python src/scripts/review.py status --run $run --lot $lot
python src/scripts/review.py collect --run $run --lot $lot --validate-only
python src/scripts/review.py collect --run $run --lot $lot

python src/scripts/merge_integrations.py --run $run --lot $lot
python src/scripts/filter_events.py --run $run --lot $lot
python src/scripts/pair_events.py --run $run --lot $lot
python src/scripts/enrich_shifts.py --run $run --lot $lot
python src/scripts/summarize_shifts.py --run $run --lot $lot
```

Omit `--lot` for the whole run, or use `--lot LATINA CALTANISSETTA`.
The direct operator commands `review.py export|validate|ingest` require one
lot; use collect for distributed batches.

```powershell
python src/scripts/run_pipeline.py --run $run --through parse_documents
python src/scripts/run_pipeline.py --run $run --from merge_integrations --through summarize_shifts
python src/scripts/run_pipeline.py --run $run --steps merge_integrations,filter_events --dry-run
python src/scripts/parse_documents.py --run $run --lot $lot --only-incomplete-pages
# Only after an interrupted semantic publication, reuse existing event artifacts:
python src/scripts/parse_documents.py --run $run --lot $lot --recover-publication
```

The runner does not silently run external review or guarantee that all gaps
are closed. Use `--verbose` for debug logging and `--json` for structured output.
Selected stages execute in canonical order; existing stage-level caches and
checkpoints remain in use. Use `--resume` for conservative V2 reuse and `--verify-retirement --json` after adoption to inspect legacy artifact candidates. The old supervisor entry points have been retired; `--config` is reserved for historical non-migrated configurations and cannot execute on published V2 lots.

## Diagnostica di un blocco o lotto

```powershell
python src/scripts/diagnose.py --run "runs/Blocco 1"
python src/scripts/diagnose.py --run "runs/Blocco 1" --lot Bologna --stage parsed
# Save a baseline before reprocessing and compare afterwards.
python src/scripts/diagnose.py --run "runs/Blocco 1" --stage parsed --out "runs/Blocco 1/diagnostics/baseline.json"
python src/scripts/diagnose.py --run "runs/Blocco 1" --stage parsed --baseline "runs/Blocco 1/diagnostics/baseline.json"
# If exactly one other completed Parsed generation exists:
python src/scripts/diagnose.py --run "runs/Blocco 1" --stage parsed --previous
```

By default the command saves a timestamped aggregate JSON in the run's
`diagnostics/` directory and prints only a concise outcome (including with
`--verbose`). Use `--json` for the whole report on stdout. `--out` must be a
new JSON file outside artifacts. See [run diagnostics](docs/run_diagnostics.md).

## Component benchmarks (isolated)

```powershell
python src/scripts/benchmark.py sample --run "runs/Blocco 1" "runs/Blocco 2-input" --pages 150 --name general-v1
python src/scripts/benchmark.py run --dataset general-v1 --component parser --name baseline
python src/scripts/benchmark.py run --dataset general-v1 --component parser --name candidate
python src/scripts/benchmark.py compare --dataset general-v1 --baseline baseline --candidate candidate
```

Use `--pdf` when sampling for OCR or end-to-end experiments. Inputs and results
stay under ignored `benchmarks/`, without modifying the source runs. See the
[benchmark workflow](docs/benchmark.md) for filters, engine settings and reference labels.

Optional legacy tools:

```powershell
$python = ".\.venv\Scripts\python.exe"
& $python src\scripts\tools\parser_recall.py
& $python src\scripts\tools\missing_timbrature.py
& $python src\scripts\tools\afternoon_export.py
& $python src\scripts\tools\clean_shifts.py
# Historical MapIndex sampling and named exports only. Use collect_pdfs for coverage.
& $python src\scripts\tools\download_from_index.py --help
```

Verification:

```powershell
& $python -m pytest
& $python -m compileall -q src
& $python -m ruff check src tests
```

## Consegna di un blocco

Lo step si esegue una volta per blocco. Ogni lotto deve avere gli indici di
scansione e di estrazione, le pagine e gli eventi della pipeline ordinaria
aggiornati fino a `filter_events`. Gli output separati di `map_drive.py`
hanno identità per pagina e uno schema differente.

```powershell
python src/scripts/crea_consegna.py --run $run --verifica
python src/scripts/crea_consegna.py --run $run
```

`--verifica` mostra gruppi, criteri e input mancanti. Il codice di uscita è 1
quando occorre completare un lotto. Per preparare i lotti del Blocco 2:

```powershell
python src/scripts/run_pipeline.py --run $run --from merge_integrations --through filter_events
# Aggiorna solo i riepiloghi v2, anche su generazioni già pubblicate.
python src/scripts/rebuild_gap_summary.py --run $run
```

Lo step legge i manifest dei lotti del blocco, verifica il percorso degli
artefatti contro il config e unisce le timbrature per dipendente prima
dell'abbinamento. La prima cartella del percorso identifica il gruppo. Il campo facoltativo `gruppo` permette di
separare aziende o quesiti diversi nella stessa città.
I lotti sono individuati dai manifest, anche prima della prima scansione.
Se esistono configurazioni sovrapposte, elencare i soli lotti operativi
nell'indice. Il Blocco 1 conserva i perimetri e i criteri storici.

Il campo facoltativo `criterio` di un lotto accetta `M P N`, `P N MF`, `N MF`,
`oltre_6_ore_con_festivi` o `in_attesa`. Nel Blocco 2 viene riconosciuta
la formula documentata nella scheda conteggi. La soglia è strettamente
superiore a sei ore. I festivi sono un sottoinsieme dei turni già inclusi
nel totale M+P+N. Per i quesiti aperti si pubblicano quesito, copertura e lacune.

L'unica nuova cartella permanente è `Consegna`, con una sottocartella per
gruppo. Durante il calcolo una cartella temporanea contiene gli abbinamenti
e i report in preparazione. Viene rimossa a fine esecuzione o in caso di errore.
Una consegna esistente è protetta. Per conservarne due usare
`--destinazione NomeCartella`. Per aggiornare solo i PDF e CSV delle lacune
usare `--solo-lacune`: in modalità `--run` legge la copertura già pubblicata
e il lavoro residuo della generazione Effective attiva (osservazioni non integrate, revisioni da completare, errori tecnici), senza ricalcolare i turni.
In modalità legacy usa soltanto la copertura.

## Copertura delle timbrature AI

    python src/scripts/event_coverage.py --run $run --json

Il report misura la rappresentazione delle osservazioni AI e non il numero di gap. Dopo il merge, rieseguire la diagnostica; nessuna nuova estrazione o review è richiesta.

## Osservazioni e revisioni

`review.py generate` produce pacchetti VLM minimi. Convertire risposte testuali
o notebook con `review.py adapt`, acquisirle con collect e approvare le correzioni
con `review.py revise`. `--legacy-csv` conserva i pacchetti contestuali precedenti.
Contratto, campi e comandi: [agent_observations.md](docs/agent_observations.md).

### Indici persistenti dell'Explorer

    python src/scripts/rebuild_explorer_index.py --run "runs/Blocco 2-input"

Solo proiezioni SQLite Parsed/Effective, con `--lot`, `--force` e `--json`.
La pipeline li produce automaticamente; questo comando serve per artefatti già
pubblicati, cambi del contratto dell'indice o riparazione. Non modifica i manifest
semantici, le integrazioni, Filtered o le consegne.

## Migrazione OCR e stati funzionali (Blocco 1)

Vedi [contratto stati funzionali](docs/functional_page_state.md) per la
rigenerazione incrementale, la cache e la preparazione della nuova Review AI.

```powershell
$run = "runs/Blocco 1"
python src/scripts/run_pipeline.py --run $run --from extract_documents --through merge_integrations
python src/scripts/review.py prepare --run $run --out "runs/review-blocco1-rapidocr.zip"
```
