# Analyze Documents — ingresso incrementale nella pipeline

`analyze_documents` è un passo esplicito, a livello di **blocco**, eseguito sui checkpoint V2 Extract/Parsed già attivi. Non modifica l'ordine o il comportamento dei passi legacy, non forza un OCR integrale, non avvia servizi AI a pagamento e non pubblica timbrature o chiusure di lacune.

## Comandi

```powershell
py src/scripts/run_pipeline.py --run "runs/Blocco 1" --steps analyze_documents --dry-run --json
py src/scripts/run_pipeline.py --run "runs/Blocco 1" --steps analyze_documents --analysis-max-regions 100
py src/scripts/run_pipeline.py --run "runs/Blocco 2-input" --steps analyze_documents --resume --analysis-max-regions 100
```

Il passo deve essere richiesto da solo: non combina ancora Scan/Collect/Extract/Parse/Composition. Non supporta `--lot`, `--from`, `--through`, `--refresh`, `--offline`, `--ocr-recovery`, `--only-incomplete-pages` o cleanup. Queste opzioni conservano il significato precedente per i passi legacy. `--verify` equivale a verifica/anteprima senza nuove scritture di analisi. Sono supportati i due blocchi Workspace registrati attualmente.

Prima di analizzare: catalogo e manifest dichiarato devono coincidere con il Workspace, il puntatore Parsed e le ricevute Extract devono corrispondere, nessun checkpoint incompleto, proiezioni attive presenti. Non si ricalcola l'intero digest di tutti i documenti due volte: durante l'analisi ogni pagina viene vincolata al layout e al predecessore esatti. Se una fonte o il documento cambia durante l'analisi, il risultato interessato è STALE/HOLD, non dichiarato corrente.

## Analisi e recupero locale

- Tutte le pagine del blocco entrano nell'inventario; priorità alle candidate e alle pagine con gap. Le pagine READY non sono escluse.
- `--analysis-census PATH --analysis-census-sha SHA256`: riuso opzionale di un census già sigillato, solo quando compatibile con le evidenze attuali. Per una nuova esecuzione non serve un census storico: il rilevatore legge il layout OCR congelato, senza ripetere l'OCR di pagina.
- `--analysis-max-pages N` e `--analysis-max-seconds S` limitano il passaggio di analisi; `--analysis-max-iterations N` (predefinito 3) limita le iterazioni per pagina. Un passaggio sospeso non avvia automaticamente ulteriore OCR, perché la sospensione può derivare da Ctrl+C. Riprendere con `--resume`.
- Dopo il passaggio completo, l'adattatore regionale tenta solo ROI ammissibili da evidenze sigillate, entro `--analysis-max-regions N` (predefinito 100, max 100, zero disabilita), `--analysis-recovery-seconds S` (predefinito 180, max 3600) e `--analysis-recovery-pages N` (predefinito 100, max 400). Si conservano i risultati già calcolati e si evitano nuove letture sovrapposte. L'output è una **proposta**; un accordo OCR non prova la correttezza o l'assenza di una timbratura. Se l'adattatore non è disponibile o non riesce a provare un prerequisito, il recupero resta HOLD.
- Nei job nati con la nuova policy di ricezione, le ricevute nuove vengono rilette dai checkpoint regionali e collegate soltanto alle pagine interessate, senza ripetere l'intero passaggio. I job precedenti restano sigillati con la loro policy originale: l'adattatore regionale può leggere i candidati verificati, ma le nuove ricevute vengono riesaminate in un ledger diagnostico separato, senza modificare la policy o l’iterazione storica. Non si modifica il digest di un job storico per farlo sembrare prodotto dalla versione successiva.
- `--resume` richiede un job esistente; una ripetizione del comando senza `--analysis-new-job` riprende il job compatibile. Il census precedente viene riconosciuto automaticamente se presente nella directory diagnostica standard e se il suo SHA coincide; altrimenti specificare `--analysis-census`/`--analysis-census-sha` originali. Se cambia la policy o la fonte del census, il comando si ferma; `--analysis-new-job` esplicito conserva i risultati precedenti e apre un nuovo snapshot.

Le analisi SQLite sono separate per blocco, nella directory `runs/diagnostics/analyze-documents/<blocco>/analysis.sqlite`. Il Workspace operativo rimane in sola lettura. Non sono ancora coperte da recupero automatico tutte le tipologie di gap (periodo, righe/tagli fisici, orientamento non dimostrato, conflitti di direzione, letture native); mantengono le rispettive lacune o evidenze di incertezza. Il percorso futuro Scan → Collect → Analyze → Composition richiederà ancora un'ammissione verificata e transazionale delle evidenze, con conservazione delle correzioni AI/manuali. Non confondere `COMPLETE_ANALYSIS` con copertura fisica completa o consegnabilità.

## Riesame delle ricevute e transizioni

Dopo l’analisi completa e il recupero regionale, il workflow riesamina automaticamente le ricevute locali esistenti, con lo stesso limite temporale del recupero e senza nuove chiamate OCR. Lo stesso passaggio si può lanciare indipendentemente, anche su un vecchio job:

```powershell
py src/scripts/reanalyze_documents.py --run "Blocco 1" --dry-run
py src/scripts/reanalyze_documents.py --run "Blocco 1" --job-id ID --max-pages 1000 --max-seconds 180
```

Il ledger `reanalysis.sqlite` nella stessa directory del blocco è append-only, distinto da `analysis.sqlite`. Verifica i sigilli delle evidenze iniziali e di ogni file di ricevuta e ricontrolla il predecessore attuale prima del riesame. Duplicati esatti vengono riusati; nuove ricevute appendono una nuova prova, con riferimento al digest del precedente riesame. Se manca un file già utilizzato, il risultato si ferma in HOLD. I risultati contengono ricerca precedente e nuova, ROI, ipotesi e transizioni diagnostiche dei gap. Non sono applicate chiusure operative senza prova indipendente; le richieste derivate o suddivise che non possono essere ricondotte esattamente all’iterazione precedente restano HOLD. La modalità `--dry-run` non scrive neppure il ledger.
