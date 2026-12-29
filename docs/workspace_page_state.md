# Stato pagina nel Workspace

Il contratto `nursind.page_state.v2` vive nelle righe di `explorer_projection`, una per lotto, riferimento e layer. La migrazione lo attiva esclusivamente su una copia SQLite esplicita. Il layer, la categoria, lo stato documentale, la confidenza OCR, lo storico e le prove di copertura conservano i propri campi.

| Stato | Criterio |
|---|---|
| `BLOCKED` | Evidenza tecnica associata alla pagina, incluso il disallineamento della sorgente |
| `EXCLUDED` | Esclusione documentale già registrata |
| `CLOSED_WITH_LIMITATIONS` | Chiusura supportata da limitazioni registrate |
| `REVIEW_REQUIRED` | Lacuna della selezione di consegna, lacuna geometrica ammessa sulla pagina senza storico o copertura non determinata |
| `READY` | Consegna già pubblicata, revisione AI completa riconciliata oppure copertura attestata e assenza di obblighi aperti |

### Revisione AI completata

`workspace integrate` accetta `--approved-review-scope RICEVUTA SHA256` per ogni pagina con attestazione
`nursind.historical_review_scope_attestation.v1`. Serve l’impronta canonica JSON approvata indipendentemente
dal produttore della risposta. Gli hash degli artefatti identificano lo ZIP e il file risposta originali.
Il comando verifica l’assegnazione, il PDF monopagina, la lettura instradata e le impronte prima di importare.
Senza attestazione resta disponibile l’importazione ordinaria, senza promozione sulla sola presenza dell’AI.
Il riepilogo predefinito e quello con `--verbose` mostrano revisione, numero di fonti e percorso del database.
Per il precedente risultato strutturato con gli identificativi delle fonti usare `--json`.

La transazione conserva la prova insieme alla fonte e ricalcola lo stato Effective.
`AI_reviewed_success` richiede lettura completa e leggibile, corrispondenza delle singole timbrature,
versione corrente e assenza di conflitti o interventi manuali. I residui automatici restano diagnostici.
La revoca della fonte ricalcola lo stato. La motivazione non attesta copertura fisica indipendente.

La proiezione conserva `page_state_reason`, `coverage_basis` e `coverage_reason`. La motivazione `published_delivery` conserva la consegnabilità già pubblicata e può coesistere con copertura sconosciuta. Una pagina Parsed con copertura sconosciuta è ricercabile tramite `coverage_unknown`. Le pagine Parsed con evidenza di blocco o esclusione conservano quella classificazione.

Explorer legge esclusivamente `page_state` della proiezione v2 per il layer richiesto. I campi di risposta `state` e `delivery_state` espongono lo stesso valore. In assenza dello stato compare “Stato non disponibile”. Il filtro `delivery_state=REVIEW_REQUIRED` comprende tutte le pagine da revisionare. Per restringere il risultato usare `page_state_reason=operational_gap` oppure `page_state_reason=coverage_unknown`. La coda richiede idoneità esplicita nella proiezione.

`delivery_gap` e `delivery_counts` conservano le evidenze usate dai report di consegna precedenti. `gap_evidence` espone la classificazione operativa o diagnostica e, dove disponibili, gli identificatori di gap, osservazione o revisione. Lo storico attivo, inattivo, staccato e d'archivio può trattenere una pagina. Per entrare nella coda automatica occorre uno storico verificato come libero da revisioni precedenti. Il censimento circoscritto degli archivi non fornisce questa autorizzazione. L'Explorer usa `operational_queue_eligible` per la selezione operativa. `ready_projection` continua a contenere timbrature valide per identità di evento.

## Revisione geometrica delle pagine senza storico

Per una proiezione v2 già attiva, `reconcile_page_state.py --geometry-identity`
ammette sulla **sola copia** le pagine Effective `READY` con `review_status=not_reviewed`,
senza storico protetto né revisione manuale e con regioni aperte nel censimento
geometrico della stessa revisione. Il comando controlla anche produttore,
identità della generazione, hash della pagina Effective, sorgente e layout.
Il filtro **Motivazione dello stato → Lacuna geometrica da verificare**
(`page_state_reason=geometry_gap`) individua queste pagine passate a
`REVIEW_REQUIRED`. Il filtro **Evidenze geometriche** continua a mostrare
anche i sospetti su pagine con storico e stati diversi.

Conservare la copia coerente del Workspace e la relativa copia di
`.geometry-gaps.sqlite` in una cartella isolata. Usare il valore `identity`
dei metadati della generazione geometrica verificata, distinto dall'hash del
file. Questa modalità sostituisce `--history-ledger` dopo la migrazione v2.

```powershell
.\.venv\Scripts\python.exe src/scripts/reconcile_page_state.py --shadow $shadow --revision $revision --geometry-identity $identity --report $report
```

Il report indica pagine modificate, riusate e saltate, regioni aperte e
identità delle timbrature prima e dopo il controllo. L'opzione `--json` stampa
lo stesso report per intero. Restano invariati Parsed, revisioni, fonti,
timbrature valide, conteggi delle consegne e ammissione alla coda automatica.
La proiezione conserva gli identificativi delle regioni ammesse. Una
ricomposizione a parità di dettaglio li mantiene. Se il dettaglio cambia a
parità di sorgente e layout, il rilevatore riesamina le regioni già ammesse
senza OCR. Una verifica inconcludente lascia la pagina da revisionare.
La risoluzione dell'ultima regione riporta in vigore lo stato ordinario.
La sola rigenerazione della cache non estende il perimetro ad altre pagine.
Una nuova ammissione richiede una nuova verifica su copia aggiornata.

## Prova su copia e cutover

Creare una copia coerente tramite l'API di backup SQLite. Usare un file distinto con suffisso `-shadow.sqlite`, la revisione attesa e il ledger pertinente. Esempio dalla radice della repository, con le variabili impostate sui percorsi locali.

```powershell
.\.venv\Scripts\python.exe src/scripts/reconcile_page_state.py --shadow $shadow --revision 3510 --history-ledger $ledger --report $report
```

Il comando opera in una transazione. Mantiene identità e payload delle timbrature, aggiorna solo i payload Explorer e salva il ledger e il riepilogo di attivazione. Un'interruzione prima del commit lascia la copia ripetibile. Se il commit è riuscito, una seconda invocazione ripubblica il report dal riepilogo persistito. L'output predefinito riporta il conteggio e il percorso del report. `--json` restituisce il report completo, con i log su stderr.

La decisione di Rosario conserva `READY` per le 54.544 pagine già consegnabili nella revisione 3510. Una modifica alle evidenze riesamina lo stato nella stessa transazione che aggiorna le proiezioni. Finché sorgente e layout restano associati alla pubblicazione, una lacuna sopravvenuta può togliere `READY` e la risoluzione dell'ultimo obbligo può ripristinarlo. Un cambio di sorgente o layout perde quella base. La prova puntuale del parser riguarda le lacune sigillate. Le firme del parser, delle composizioni e del formato delle prove restano quelle esistenti.

## Finestra di attivazione

L'attivazione richiede approvazione separata. Il clone di verifica serve per l'accettazione. La pubblicazione usa una nuova copia dello snapshot operativo preso durante la finestra autorizzata.

1. Disabilitare temporaneamente le scritture. Fermare API, worker, acquisizioni e altri processi che tengono aperto `runs/.workspace.sqlite`. Verificare che non ci siano pubblicazioni Parsed pendenti. Se la revisione è avanzata, riconciliare il ledger con il nuovo snapshot fisico prima di proseguire.
2. Registrare revisione, commit backend ed Explorer, versione frontend servita e hash del report. Fare checkpoint SQLite a connessioni chiuse usando una sola connessione di manutenzione. Dopo `PRAGMA wal_checkpoint(TRUNCATE)` richiedere esito senza writer o reader occupati, chiudere quella connessione e verificare che nessun WAL contenga transazioni da applicare. Ripetere il controllo per il candidato e per l'eventuale ripristino.
3. Eseguire il backup SQLite nello stesso volume NTFS, accanto al DB operativo, su un nuovo `workspace-cutover-shadow.sqlite`. Riconciliare la copia con il comando precedente e la revisione effettiva. Verificare integrità SQLite, identità di pagine e timbrature, payload delle timbrature, fonti, revisioni, manifest e prove. Alla revisione 3510 i riferimenti di accettazione sono 1.892.070 timbrature, 54.544 `READY`, 1.946 `REVIEW_REQUIRED`, 16.088 `EXCLUDED`, 12 `CLOSED_WITH_LIMITATIONS` e coda a zero.
4. Tenere chiusa al traffico l'intera applicazione mentre si allineano backend, bundle Explorer e puntatore del submodule ai commit verificati. Con tutte le connessioni SQLite chiuse e i file sullo stesso volume, usare un'unica sostituzione del file. Il percorso di rollback deve essere nuovo. Eseguire solo dopo approvazione.

```powershell
$operational = (Resolve-Path -LiteralPath 'runs/.workspace.sqlite').Path
$candidate = (Resolve-Path -LiteralPath 'runs/workspace-cutover-shadow.sqlite').Path
$rollback = Join-Path (Split-Path -Parent $operational) 'workspace-pre-page-state.sqlite'
if (Test-Path -LiteralPath $rollback) { throw 'Percorso di rollback già esistente' }
[IO.File]::Replace($candidate, $operational, $rollback)
```

5. Prima di riaprire le scritture, ripetere i controlli in sola lettura. Verificare i cinque filtri, le motivazioni, i badge, il raggruppamento e la pagina Inspector. Verificare che la coda e il filtro `Da revisionare` abbiano denominatori distinti. La sostituzione cambia la proiezione degli stati, i filtri Explorer e l'ammissione alle azioni di recupero. Il flusso delle timbrature, i conteggi della consegna e gli artefatti già prodotti si conservano. La procedura non prevede la rigenerazione della consegna durante la finestra.

Se un controllo fallisce prima di riaprire le scritture, chiudere le connessioni, conservare il candidato installato sotto un percorso separato con un'altra `File.Replace` e rimettere `$rollback` sul percorso operativo. Ripristinare la coppia backend/frontend precedente e ripetere il controllo di revisione e delle timbrature. Dopo la riapertura delle scritture, acquisire e verificare anche la revisione corrente prima di qualsiasi ripristino. Una sostituzione diretta con il backup pre-finestra perderebbe le modifiche successive.

```powershell
$failed = Join-Path (Split-Path -Parent $operational) 'workspace-candidate-failed.sqlite'
if (Test-Path -LiteralPath $failed) { throw 'Percorso candidato fallito già esistente' }
[IO.File]::Replace($rollback, $operational, $failed)
```
