# S1 — Ledger di ripresa

## Confine

Il diario storico `artifacts/documents/.tasks/tasks.sqlite` resta privato del
coordinatore di estrazione: contiene task, dipendenze, fingerprint degli input,
stato, risultato, percorso e digest, tentativi e identità del checkpoint OCR.
`TaskGraph` continua a usare `TaskStore.cached` (verifica su disco); la ripresa
del journal avviene sotto il lock già acquisito da `run_extraction`. Non si
spostano né si riscrivono i checkpoint OCR storici in S1.

Il nuovo ledger è additivo nel DB Workspace, anche prima dell'import Parsed:
`checkpoint_lots`, `checkpoint_units`, `checkpoint_dependencies`. La migrazione
è DDL transazionale, ripetibile, senza cambiare schema 1 o revisione delle fonti.
Un lotto usa l'identità Workspace già esistente, cioè il percorso artifacts
relativo alla radice del Workspace (es. `Blocco 1/Grosseto/artifacts`).
Il lock è per lotto e DB, non per worker: solo chi lo detiene recupera RUNNING
come interrupted. Le transazioni SQLite brevi serializzano le scritture, non
l'elaborazione indipendente di altri lotti. Nessun worker scrive nel ledger.

## Modalità

| Modalità | Stage migrato | Stage storico |
|---|---|---|
| Default | Resume: batch indicizzato di pending/interrupted/retry | Esecuzione precedente |
| `--resume` | Resume | Audit conservativo V2 già esistente |
| `--verify` | Verifica ricevute dei completati, invalida solo rami non validi, quindi Resume | Audit V2 |
| `--refresh` | Aggiorna inventario/identità, registra il piano cambiato, quindi Resume | Riesegue gli step selezionati |

S1 non registra ancora adapter di produzione in `CHECKPOINT_ACTIONS`
(`core.pipeline.checkpoint_modes`). S2 registra Scan/Extract, S3 Parse. Ogni
adapter riceve `mode`, gestisce scoperta, Verify e Refresh secondo la tabella,
ritorna `{"status":"ok"|"warning"|"interrupted", "stats":{...}}` e deve dichiarare
`ok` soltanto dopo pubblicazione completa; warning/interrupted fermano gli
step successivi del lotto. Un lotto con checkpoint incompleti non può essere
consegnato dal Workspace (controllo nella stessa snapshot di group_identity).
La consegna legacy non adotta il ledger in S1; la dismissione resta a S7.

Resume non richiede la rilettura del piano completo né degli output completati:
la query `PENDING_SQL` usa l'indice parziale `checkpoint_pending` e verifica
soltanto le dipendenze delle unità candidate. Le statistiche consultano gli
indici SQLite, non i file. Verify invece verifica tutti i digest delle ricevute;
per output SQLite in altre tabelle, il consumer fornisce `validate_result`.
Un documento mancante è rilevato da Verify, non da Resume. Refresh non è
sinonimo di ripetizione retroattiva OCR: le richieste esplicite esistenti di
reprocess continuano ad avere il proprio significato.

## Identità, revisione e retry

- `WorkKey(step, unit)` è la chiave stabile all'interno del lotto (per una
  pagina, unit = page_ref). `input_id` identifica la fonte/revisione effettiva;
  S2/S3 conservano anche SHA-256 PDF e numero pagina 1-based nei record sorgente.
- `logical_version` identifica il contratto di risultato e
  `configuration_id(settings, relevant=[...])` esclusivamente i parametri
  semantici pertinenti allo step. Esempi: revisione Drive/hash PDF per Extract,
  contratto di checkpoint per OCR, versione e configurazione parser per Parse.
  Le strategie di composizione non fanno parte dell'identità Parse.
- Workers, thread, dimensione batch, max_in_flight, logging, profiling e limiti
  di retry non cambiano la revisione. Per OCR si mantiene la precedente policy
  di compatibilità: opzioni/motore e firma OCR sono provenienza delle letture,
  non un ordine automatico di rielaborazione dei checkpoint compatibili.
- Nuovi input, cambi di identità/versione/config rilevante/dipendenze o
  invalidazione esplicita/Verify incrementano la revisione del lotto; i soli
  cambi di stati/tentativi non la incrementano. Non confondere tale revisione
  con metadata.revision (revisioni delle fonti e proiezioni Workspace).
- `register_plan` accetta un delta; `replace_step="..."` indica un piano
  completo e rende retired le unità non più incluse, invalidandone i dipendenti.
  Usare un'unità inventario per dichiarare anche un piano operativo vuoto.
  Chiamare prima di dispatch, non in parallelo ai worker.
- Errori transitori diventano retry fino a max_failures (default 3 tentativi
  falliti); errore definitivo o budget esaurito diventa failed. Il recupero di
  un'interruzione non consuma il budget degli errori. Un errore definitivo non
  viene ritentato automaticamente: invalidare dopo aver risolto la causa.
  Le dipendenze non completate impediscono nuove claim e il lotto resta incompleto.

## Utilizzo per S2 e S3

```python
from core.pipeline.checkpoint_modes import ExecutionMode
from core.pipeline.checkpoint_plan import WorkKey, WorkUnit, configuration_id
from core.workspace.store import Workspace

ws = Workspace(db_path)
with ws.checkpoints(lot_id) as cp:
    # S2: solo prima pianificazione o Refresh (oppure delta da fonte cambiata).
    if needs_plan or mode == ExecutionMode.REFRESH:
        cp.register_plan([
            WorkUnit(WorkKey("extract_documents", file_id),
                     pdf_sha256, "page_record_v1",
                     configuration_id(settings, relevant=[]))
        ], replace_step="extract_documents")
    if mode == ExecutionMode.VERIFY:
        cp.verify("extract_documents")
    while batch := cp.claim("extract_documents", limit=16):
        for claim in batch:
            # Validare identità/contratto dei file già pubblicati dopo un crash;
            # altrimenti rigenerare atomicamente la singola unità.
            path = publish_or_adopt_verified_file(claim)
            cp.confirm(claim, {"output": str(path)}, artifacts=[path])
    # S3: registrare il piano Parse con dependency sull'unità Extract
    # e confermare la scrittura Parsed nella stessa transazione.
    for claim in cp.claim("parse_documents", limit=16):
        with ws.transaction(write=True) as db:
            result = write_parsed_unit(db, claim)
            cp.confirm(claim, result, db=db)
```

Le funzioni di pubblicazione sono segnaposto per S2/S3, non implementazioni
duplicative. `confirm` verifica il digest del file già scritto; un risultato
SQLite e il completamento vengono committati o annullati insieme. Il risultato
deve essere JSON serializzabile, e il codice fornito a `fail` non deve contenere
dati personali. Una claim obsoleta non può confermare una nuova esecuzione.
L'adapter può chiamare `cp.fail(claim, "source_unavailable", retryable=True)`.

```powershell
python src/scripts/workspace.py checkpoint-status "Blocco 1/Grosseto/artifacts"
python src/scripts/workspace.py checkpoint-status "Blocco 1/Grosseto/artifacts" --json
```

Il comando è read-only, non migra il DB, non apre output, e mostra contatori
per step, revisione e completezza del lavoro registrato (non certifica la
completezza di fasi non migrate). Nessun piano registrato = non completo.
Il codice di uscita riguarda l'esito della lettura, non la completezza.

## Test

`tests/test_checkpoint_store.py`: 12.000 completati e tre pendenti, EXPLAIN
QUERY PLAN, zero accessi ai file in Resume, file mancanti in Verify,
interruzione, concorrenza fra scope, tentativi esauriti, rollback e worker
settings. `tests/test_pipeline_runner.py`: default, Verify, Refresh e arresto
su warning. `tests/test_task_graph.py` e `tests/test_extraction_resume_compatibility.py`:
regressione del journal OCR storico.
