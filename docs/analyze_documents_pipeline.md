# Analyze Documents — ingresso incrementale nella pipeline

`analyze_documents` è un passo esplicito, a livello di **blocco**, eseguito sui checkpoint V2 Extract/Parsed già attivi. Non modifica l'ordine o il comportamento dei passi legacy, non forza un OCR integrale, non avvia servizi AI a pagamento e non pubblica timbrature o chiusure di lacune.

## Comandi

```powershell
py src/scripts/run_pipeline.py --run "runs/Blocco 1" --steps analyze_documents --dry-run --json
py src/scripts/run_pipeline.py --run "runs/Blocco 1" --steps analyze_documents --analysis-max-regions 100
py src/scripts/run_pipeline.py --run "runs/Blocco 2-input" --steps analyze_documents --resume --analysis-max-regions 100
```

Il passo semplice `--steps analyze_documents` continua a usare soltanto Extract/Parsed già verificati. La sequenza opt-in per un blocco futuro registrato è:

```powershell
py src/scripts/run_pipeline.py --run "runs/Blocco 1" --through analyze_documents --dry-run
py src/scripts/run_pipeline.py --run "runs/Blocco 1" --through analyze_documents --resume
py src/scripts/run_pipeline.py --run "runs/Blocco 2-input" --steps scan_documents,collect_pdfs,analyze_documents
```

`scan` è il nome legacy (equivalente a `scan_documents` nella nuova sequenza). Per ciascun lotto dichiarato, se il checkpoint Extract/Parsed, il manifest e l'inventario della proiezione sono esatti, si riusa tutto senza riscan o OCR. Solo i lotti non allineati e non protetti riprendono Scan e Collect, poi Extract **offline** sui PDF raccolti e Parse mediante gli stessi coordinatori checkpoint V2 in modalità Resume; ogni fase viene invocata una sola volta e la successiva parte solo su successo esplicito. Non vengono avviati retry OCR forzati, Refresh o pipeline legacy di consegna. Per un lotto già contenente integrazioni AI/manuali, detached sources, una generazione Parsed attiva ma non verificabile o una pubblicazione scoped non verificabile si richiede invece un intervento protetto esplicito. Questa guardia viene verificata prima di ogni fase: la ripresa automatica è destinata ai lotti nuovi o interrotti prima della prima pubblicazione Parsed. Se esiste già un job Analyze e occorrono nuovi passaggi upstream, è necessario `--analysis-new-job` per non rietichettare il vecchio snapshot. Il `--resume` della sequenza può riprendere i checkpoint upstream anche prima della creazione del primo job Analyze. L'analisi di blocco parte soltanto dopo la verifica di tutti i lotti; Composition operativa non è inclusa. Nella sequenza si ammette `--through analyze_documents` con `--from scan` opzionale; il passo semplice non usa intervalli. Non supporta `--lot`, `--skip`, `--refresh`, `--offline`, `--ocr-recovery`, `--only-incomplete-pages` o cleanup. Queste opzioni conservano il significato precedente per i passi legacy. `--verify` equivale a verifica/anteprima senza nuove scritture di analisi. Sono supportati i due scope Workspace registrati attualmente; per nomi di blocco ulteriori serve la migrazione esplicita descritta in [Registro blocchi Analyze](analyze_block_registry_contract.md). Il catalogo centrale deve già contenere il blocco: nessun bootstrap implicito.

Prima di analizzare: catalogo e manifest dichiarato devono coincidere con il Workspace, il puntatore Parsed e le ricevute Extract devono corrispondere, nessun checkpoint incompleto, proiezioni attive presenti. Non si ricalcola l'intero digest di tutti i documenti due volte: durante l'analisi ogni pagina viene vincolata al layout e al predecessore esatti. Se una fonte o il documento cambia durante l'analisi, il risultato interessato è STALE/HOLD, non dichiarato corrente.

## Analisi e recupero locale

- Tutte le pagine del blocco entrano nell'inventario; priorità alle candidate e alle pagine con gap. Le pagine READY non sono escluse.
- `--analysis-census PATH --analysis-census-sha SHA256`: riuso opzionale di un census già sigillato, solo quando compatibile con le evidenze attuali. Per una nuova esecuzione non serve un census storico: il rilevatore legge il layout OCR congelato, senza ripetere l'OCR di pagina.
- `--analysis-max-pages N` e `--analysis-max-seconds S` limitano il passaggio di analisi; `--analysis-max-iterations N` (predefinito 3) limita le iterazioni per pagina. Un passaggio sospeso non avvia automaticamente ulteriore OCR, perché la sospensione può derivare da Ctrl+C. Riprendere con `--resume`.
- Dopo il passaggio completo, l'adattatore regionale tenta solo ROI ammissibili da evidenze sigillate, entro `--analysis-max-regions N` (predefinito 100, max 100, zero disabilita), `--analysis-recovery-seconds S` (predefinito 180, max 3600) e `--analysis-recovery-pages N` (predefinito 100, max 400). Si conservano i risultati già calcolati e si evitano nuove letture sovrapposte. L'output è una **proposta**; un accordo OCR non prova la correttezza o l'assenza di una timbratura. Se l'adattatore non è disponibile o non riesce a provare un prerequisito, il recupero resta HOLD.
- Nei job nati con la nuova policy di ricezione, le ricevute nuove vengono rilette dai checkpoint regionali e collegate soltanto alle pagine interessate, senza ripetere l'intero passaggio. I job precedenti restano sigillati con la loro policy originale: l'adattatore regionale può leggere i candidati verificati, ma le nuove ricevute vengono riesaminate in un ledger diagnostico separato, senza modificare la policy o l’iterazione storica. Non si modifica il digest di un job storico per farlo sembrare prodotto dalla versione successiva.
- Per il passo semplice `--steps analyze_documents`, `--resume` richiede un job Analyze esistente; nella sequenza riprende anche checkpoint upstream senza job Analyze ancora creato. una ripetizione del comando senza `--analysis-new-job` riprende il job compatibile. Il census precedente viene riconosciuto automaticamente se presente nella directory diagnostica standard e se il suo SHA coincide; altrimenti specificare `--analysis-census`/`--analysis-census-sha` originali. Se cambia la policy o la fonte del census, il comando si ferma; `--analysis-new-job` esplicito conserva i risultati precedenti e apre un nuovo snapshot.

Le analisi SQLite sono separate per blocco, nella directory `runs/diagnostics/analyze-documents/<blocco>/analysis.sqlite`. Il Workspace operativo rimane in sola lettura. Non sono ancora coperte da recupero automatico tutte le tipologie di gap (periodo, righe/tagli fisici, orientamento non dimostrato, conflitti di direzione, letture native); mantengono le rispettive lacune o evidenze di incertezza. Il percorso futuro Scan → Collect → Analyze → Composition richiederà ancora un'ammissione verificata e transazionale delle evidenze, con conservazione delle correzioni AI/manuali. Non confondere `COMPLETE_ANALYSIS` con copertura fisica completa o consegnabilità.

## Riesame delle ricevute e transizioni

Dopo l’analisi completa e il recupero regionale, il workflow riesamina automaticamente le ricevute locali esistenti, con lo stesso limite temporale del recupero e senza nuove chiamate OCR. Lo stesso passaggio si può lanciare indipendentemente, anche su un vecchio job:

```powershell
py src/scripts/reanalyze_documents.py --run "Blocco 1" --dry-run
py src/scripts/reanalyze_documents.py --run "Blocco 1" --job-id ID --max-pages 1000 --max-seconds 180
```

Il ledger `reanalysis.sqlite` nella stessa directory del blocco è append-only, distinto da `analysis.sqlite`. Verifica i sigilli delle evidenze iniziali e di ogni file di ricevuta e ricontrolla il predecessore attuale prima del riesame. Duplicati esatti vengono riusati; nuove ricevute appendono una nuova prova, con riferimento al digest del precedente riesame. Se manca un file già utilizzato, il risultato si ferma in HOLD. I risultati contengono ricerca precedente e nuova, ROI, ipotesi e transizioni diagnostiche dei gap. Non sono applicate chiusure operative senza prova indipendente; le richieste derivate o suddivise che non possono essere ricondotte esattamente all’iterazione precedente restano HOLD. La modalità `--dry-run` non scrive neppure il ledger.
