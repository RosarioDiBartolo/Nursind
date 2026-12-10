# Pipeline Commands

All commands read `pipeline.json` by default:

```powershell
$python = ".\.venv\Scripts\python.exe"

& $python src\scripts\scan.py
& $python src\scripts\extract_documents.py
& $python src\scripts\extract_events.py
& $python src\scripts\filter_midnight.py
& $python src\scripts\pair_events.py
& $python src\scripts\enrich_shifts.py
& $python src\scripts\summarize_shifts.py
```

Run selected steps in canonical order with the pipeline runner:

```powershell
& $python src\scripts\run_pipeline.py scan extract_events summarize_shifts
& $python src\scripts\run_pipeline.py --from extract_events --through summarize_shifts
& $python src\scripts\run_pipeline.py --steps scan,pairing,summary --skip pairing
```

Use another configuration with `--config path\to\pipeline.json`. Add
`--verbose` for debug logging.

Optional tools:

```powershell
& $python src\scripts\tools\parser_recall.py
& $python src\scripts\tools\missing_timbrature.py
& $python src\scripts\tools\afternoon_export.py
& $python src\scripts\tools\clean_shifts.py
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
aggiornati fino a `filter_midnight`. Gli output separati di `map_drive.py`
hanno identità per pagina e uno schema differente.

```powershell
& $python src/scripts/run_pipeline.py crea_consegna --blocco "runs/Blocco 2" --verifica
& $python src/scripts/run_pipeline.py crea_consegna --blocco "runs/Blocco 2"
```

`--verifica` mostra gruppi, criteri e input mancanti. Il codice di uscita è 1
quando occorre completare un lotto. Per preparare i lotti del Blocco 2:

```powershell
$base = "runs/Blocco 2"
$indice = Get-Content "$base/indice.json" -Raw -Encoding utf8 | ConvertFrom-Json
foreach ($lotto in $indice.runs) {
    & $python src/scripts/run_pipeline.py --config (Join-Path $base $lotto.config) --through filter_midnight
    if ($LASTEXITCODE) { throw "Pipeline interrotta per $($lotto.folder)" }
}
```

Lo step legge le voci `runs` di `indice.json`, verifica il percorso degli
artefatti contro il config e unisce le timbrature per dipendente prima
dell'abbinamento. La prima cartella del percorso identifica il gruppo. Il campo facoltativo `gruppo` permette di
separare aziende o quesiti diversi nella stessa città.
Per un nuovo blocco semplice può anche scoprire i `pipeline.json` direttamente.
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
dalla copertura già pubblicata usare `--solo-lacune`.

## Semantic mode (opt-in)

Existing valid event publications can be migrated without OCR or reparsing.
See [Semantic Pipeline v2](docs/semantic_pipeline_v2.md) for generation contracts.

```powershell
& $python src/scripts/run_pipeline.py --semantic-v2 --config path/to/pipeline.json --from merge_integrations --through summarize_shifts
& $python src/scripts/pipeline_supervisore_b2.py --semantic-v2 --block "runs/Blocco 2-input" --dry-run --through filter_midnight
& $python src/scripts/riprendi_blocco.py --semantic-v2 --plan-only --through filter_midnight
```

Both block coordinators keep separate semantic state/report directories and
never use legacy output replacement for canonical generations. Review remains
an explicit external stage. Compare a V2 delivery against the V1 delivery in a
new destination before release. Do not remove legacy readers or regenerate all
lots merely because this branch changes a conservative source fingerprint.
