# Stato pagina nel Workspace

Il contratto `nursind.page_state.v2` vive nelle righe di `explorer_projection`, una per lotto, riferimento e layer. La migrazione lo attiva esclusivamente su una copia SQLite esplicita. Il layer, la categoria, lo stato documentale, la confidenza OCR, lo storico e le prove di copertura conservano i propri campi.

| Stato | Criterio |
|---|---|
| `BLOCKED` | Evidenza tecnica associata alla pagina, incluso il disallineamento della sorgente |
| `EXCLUDED` | Esclusione documentale già registrata |
| `CLOSED_WITH_LIMITATIONS` | Chiusura supportata da limitazioni registrate |
| `REVIEW_REQUIRED` | Lacuna della selezione di consegna o copertura non determinata |
| `READY` | Consegna già pubblicata, oppure copertura attestata e assenza di obblighi aperti |

La proiezione conserva `page_state_reason`, `coverage_basis` e `coverage_reason`. La motivazione `published_delivery` conserva la consegnabilità già pubblicata e può coesistere con copertura sconosciuta. Una pagina Parsed con copertura sconosciuta è ricercabile tramite `coverage_unknown`. Le pagine Parsed con evidenza di blocco o esclusione conservano quella classificazione.

`state` e `delivery_state` sono alias di `page_state` sulle righe migrate. I link precedenti con `NEEDS_REVIEW` o `NOT_EVALUATED` selezionano rispettivamente le motivazioni `operational_gap` e `coverage_unknown`. Il filtro `REVIEW_REQUIRED` comprende entrambe. I riepiloghi contano le pagine nello stesso perimetro filtrato dei risultati e dei gruppi.

`delivery_gap` e `delivery_counts` conservano le evidenze usate dai report di consegna precedenti. `gap_evidence` espone la classificazione operativa o diagnostica e, dove disponibili, gli identificatori di gap, osservazione o revisione. Lo storico attivo, inattivo, staccato e d'archivio può trattenere una pagina. Per entrare nella coda automatica occorre uno storico verificato come libero da revisioni precedenti. Il censimento circoscritto degli archivi non fornisce questa autorizzazione. L'Explorer usa `operational_queue_eligible` per la selezione operativa. `ready_projection` continua a contenere timbrature valide per identità di evento.

## Prova su copia e cutover

Creare una copia coerente tramite l'API di backup SQLite. Usare un file distinto con suffisso `-shadow.sqlite`, la revisione attesa e il ledger pertinente. Esempio dalla radice della repository, con le variabili impostate sui percorsi locali.

```powershell
.\.venv\Scripts\python.exe src/scripts/reconcile_page_state.py --shadow $shadow --revision 3510 --history-ledger $ledger --report $report
```

Il comando opera in una transazione. Mantiene identità e payload delle timbrature, aggiorna solo i payload Explorer e salva il ledger e il riepilogo di attivazione. Un'interruzione prima del commit lascia la copia ripetibile. Se il commit è riuscito, una seconda invocazione ripubblica il report dal riepilogo persistito. L'output predefinito riporta il conteggio e il percorso del report. `--json` restituisce il report completo, con i log su stderr.

Il cutover richiede una decisione separata sulla semantica di consegnabilità e un nuovo confronto sullo snapshot operativo corrente. Conservare una copia verificata del Workspace precedente e attivare backend e frontend insieme. Le identità del parser e delle composizioni restano quelle esistenti, comprese le prove dei gap già ammesse.
