# Quattro aggiunte documentali verificate

Il contratto `nursind.documentary_additions.v1` usa una fonte `history` con
operazione `VERIFIED_DOCUMENTARY_ADDITIONS` e origine `documentary_verified`.
Non richiede migrazioni SQLite. Ogni evento conserva una prova PDF indipendente
(SHA, pagina fisica, bounding box normalizzata), senza riutilizzare gli indici
del nuovo OCR nel vecchio layout. Parsed, layout e precedenti entità restano
immutati. Non attribuisce review AI/manuale, copertura completa o verified_clear.

La preparazione è limitata a quattro occorrenze confermate su due pagine di un
documento. Verifica sigilli, PDF, crop, identità dell'evento candidato, archivio
storico e tutti gli alias correnti. Qualsiasi fonte preesistente sulla pagina,
storia incerta, duplicato, variazione di revisione o di codice blocca l'operazione.
Le altre fonti del documento, anche AI/manuali inattive, restano identiche.

Il writer ricompone con le fonti esistenti, controlla il delta prima di scrivere
e pubblica solo le due righe Effective interessate. Conserva esattamente le
proiezioni delle altre pagine e tutte le righe Parsed/READY precedenti. Lo stato
canonico viene calcolato dal writer ordinario; nessun READY è imposto alla pagina.
La compatibilità con i due predecessori di proiezione già in uso è vincolata
agli hash esatti dell'estensione: non concede clearance e non relabelizza cache.

## Esito Ragusa, 28 dicembre 2026

Revisione LIVE verificata nuovamente: **3541**, invariata. Nella copia isolata:

- 4 eventi aggiunti; 0 rimossi, duplicati o eventi precedenti modificati;
- 110 fonti precedenti del documento conservate;
- solo 2 dettagli e 2 righe Explorer modificati; 4 righe READY nuove;
- pagine 22 e 109 ancora REVIEW_REQUIRED, scoped_nonintersection;
- manual_reviewed=false e operational_queue_eligible=false su entrambe;
- quattro eventi documentali presenti nella risposta API di Explorer;
- rollback da backup verificato, con revisione monotona nella copia.

Artefatti locali in `runs/diagnostics/attendance-preview/ragusa-four-additions-verified/`:
`summary.json`, `bundle.json`, `explorer-preview.json`, `explorer-preview.sqlite`
(copia con le aggiunte), `trial.sqlite` (copia ripristinata), `application/backup.json`.
Non contengono cambi LIVE e non vanno committati. Le righe di log “AI Review”
indicano il replay locale delle fonti già esistenti: nessuna nuova review/modello.

36 test finali passati: prove e alias, duplicati, conservazione, CLI normale/
verbose/JSON, rollback e rifiuto di revisioni/proiezioni/fonti concorrenti,
compatibilità esatta, writer incrementale e fonti manuali. Ulteriori 7 test
preview/Medium erano passati durante lo sviluppo, incluso heartbeat in attesa.
Il test HTTP preesistente `test_manual_source_api_validates_scope_and_revision`
si è bloccato nell'avvio di TestClient ed è stato interrotto: verifica HTTP/browser
non completata. Verificata la funzione di risposta API sul database isolato.

## Comandi dalla radice del repository

Dry-run ripetibile scegliendo una nuova cartella output (rifiuta copie esistenti):

```powershell
.venv\Scripts\python.exe src/scripts/verified_documentary_additions.py --workspace runs/.workspace.sqlite --dry-run --adjudication runs/diagnostics/attendance-preview/candidate-visual-pilot-20261228/adjudication.json --guard runs/diagnostics/attendance-preview/candidate-visual-pilot-20261228/duplicate-guard.json --sources runs/sources --output runs/diagnostics/attendance-preview/ragusa-four-additions-recheck
```

Esito atteso: DRY_RUN_VERIFIED, added=4, removed=0, rollback=ROLLED_BACK.
Il bundle già verificato ha digest
`93d859212e1d400c564592c4036ec8d4d8c6c2fb3210a9a297b74361b721eaf8`.

Comando operativo preparato ma **non eseguito**. Prima di applicare, il backend
che usa Workspace deve eseguire questo stesso codice; evitare scrittori con
versioni precedenti, che non comprendono la nuova operazione. Nessun restart o
deploy è stato effettuato. Il comando verifica nuovamente la prova completa e
la revisione sotto lock, salva il backup prima del commit e applica tutto in
un'unica transazione; un secondo tentativo non può duplicare le aggiunte.

```powershell
.venv\Scripts\python.exe src/scripts/verified_documentary_additions.py --workspace runs/.workspace.sqlite --apply runs/diagnostics/attendance-preview/ragusa-four-additions-verified/bundle.json --approve-digest 93d859212e1d400c564592c4036ec8d4d8c6c2fb3210a9a297b74361b721eaf8 --output runs/diagnostics/attendance-preview/ragusa-four-additions-live
```

Rollback, solo dopo quell'applicazione e prima di altre scritture:

```powershell
.venv\Scripts\python.exe src/scripts/verified_documentary_additions.py --workspace runs/.workspace.sqlite --rollback runs/diagnostics/attendance-preview/ragusa-four-additions-live/backup.json
```

Il rollback ripristina i dati e rimuove soltanto le nuove fonti, mantenendo la
revisione monotona. Rifiuta qualunque drift di revisione, proiezioni o sorgenti.
Eseguire il rollback dei dati prima di tornare a codice precedente. Un backup
presente senza result.json non prova che il commit sia avvenuto: la verifica
del rollback controlla la revisione e lo snapshot effettivamente pubblicato.

Tutti i comandi: exit 0 successo, exit 1 fallimento, INFO e heartbeat su stderr,
riepilogo breve su stdout; `--json` abilita l'output strutturato.
