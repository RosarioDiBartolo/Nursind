# Supervisione: flusso V2

Il runner canonico sostituisce gli entry point pubblici del supervisore storico. La ripresa V2 non legge né scrive `Supervisione/` o `artifacts/.supervisor/`.

Le modalità Resume, Verify e Refresh per gli step migrati nel ledger
Workspace sono documentate in [S1 Checkpoint](refactoring/CHECKPOINTS.md).
Le fasi non migrate mantengono l'audit V2 e il comportamento storico.

```powershell
$run = "runs/Blocco 2-input"
python src/scripts/run_pipeline.py --run $run --resume --dry-run --json
python src/scripts/run_pipeline.py --run $run --resume --through parse_documents
python src/scripts/parse_documents.py --run $run --only-incomplete-pages
python src/scripts/run_pipeline.py --run $run --from merge_integrations --through filter_events
```

La review esterna resta esplicita, mediante `review.py`. Il runner verifica le fasi riusabili, prosegue sugli altri lotti se uno fallisce e rende disponibili gli esiti con `--json`. Le soglie e i report diagnostici specifici del vecchio supervisore non sono riprodotti integralmente; conservare i report storici e gli hold non risolti. La ripresa dei turni non usa ancora ricevute separate e riesegue le relative fasi.

Per le run già migrate, adottare senza riparsare e verificare la dismissione come descritto in [Semantic Pipeline v2](semantic_pipeline_v2.md). I dati locali non vengono eliminati.

Il supervisore precedente è documentato nella storia Git di questo file. I moduli interni sono conservati per la regressione delle run storiche non migrate.
