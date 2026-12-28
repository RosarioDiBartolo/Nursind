# Aggiunte documentali verificate

Il contratto `nursind.documentary_additions.v1` usa una fonte `history` con
operazione `VERIFIED_DOCUMENTARY_ADDITIONS` e origine `documentary_verified`.
Ogni evento conserva una prova PDF indipendente (SHA, pagina fisica, bounding
box normalizzata), senza riutilizzare gli indici OCR nel vecchio layout.
Non richiede migrazioni SQLite e non attribuisce review AI/manuale,
copertura completa o `verified_clear`.

Ogni bundle riguarda un solo documento/lotto e un numero dichiarato di eventi
confermati (1–64; default 4). Un'ancora multipla resta esclusa. La preparazione
verifica sigilli, PDF, crop, identità dell'evento, archivio storico e alias
correnti; richiede `scoped_nonintersection`, assenza di revisioni sulla pagina
e assenza di duplicati. Mantiene separate `preview_revision`,
`evidence_revision` e revisione corrente. Una revisione successiva è ammessa
solo con baseline del dettaglio identica alla prova storica e tutti i controlli
correnti superati. Non si modificano i sigilli delle prove per aggiornarle.

Il writer ricontrolla il bundle, ricompone le fonti e verifica il delta prima
del commit. Conserva entità, layout, fonti precedenti (incluse AI/manuali
inattive), righe Parsed/READY e proiezioni delle pagine non selezionate.
Pubblica solo le righe Effective interessate e le nuove timbrature.
Lo stato pagina viene ricalcolato senza imporre READY. Backup prima del commit,
transazione atomica e revisione esatta impediscono applicazioni duplicate.

## Prove completate

Il pilot Ragusa isolato ha verificato +4 eventi, zero perdite, 110 fonti
conservate e rollback. Il coordinatore ha successivamente comunicato
l'applicazione LIVE a revisione 3542 e l'aggiunta dell'overlay PDF Explorer.
Questo incremento non modifica quell'overlay né i dati LIVE.

Mantova: `runs/diagnostics/attendance-preview/mantova-additions-3542/summary.json`
riporta `SEQUENCE_VERIFIED`: tre applicazioni isolate da 6 eventi, revisioni
3542 → 3543 → 3544 → 3545, zero rimozioni/modifiche precedenti, rispettivamente
17, 17 e 14 fonti conservate. Le 2 candidate con ancora multipla restano HOLD.
Ogni preparazione conserva evidence_revision=3542 e preview_revision=3541.
Tutte le pagine restano REVIEW_REQUIRED, senza review manuale o ammissione
automatica alla coda operativa. Verificati rifiuto delle candidate HOLD,
fonte cambiata e rollback inverso dei tre documenti, fino alla revisione 3548
della sola copia isolata.

`step-N/` contiene bundle, summary e risposta Explorer; `apply-N/` contiene
backup e risultato isolati. `explorer-preview.sqlite` conserva la copia con
18 aggiunte; `sequence.sqlite` è la copia ripristinata. Artefatti locali,
non da committare. Le risposte sono state verificate attraverso la funzione
API usata da Explorer; HTTP/browser non verificati in questo incremento.
29 test mirati coprono prove, scope, duplicati, baseline, CLI normale/verbose/
JSON e rollback con drift di revisione, proiezioni e fonti.

## Handoff Mantova dalla radice del repository

Non eseguire le tre applicazioni in parallelo. Il backend deve usare questo
codice. Nessun restart, deploy o applicazione LIVE eseguiti da questa sessione.
I bundle verificati sono utilizzabili solo alle rispettive revisioni previste;
un cambiamento concorrente li blocca. Non editarli: ripreparare con dry-run e
ricontrollare il risultato. Usare nuove cartelle output per ogni tentativo.

Preparazione di ciascun documento: assegnare `$i` a 1, poi 2, poi 3;
eseguire dry-run e applicazione di quel documento prima di passare al prossimo.
Il riepilogo è locale, non una sorgente di autorizzazione: ogni prova è
ricontrollata dal comando.

```powershell
$cli = 'src/scripts/verified_documentary_additions.py'
$root = 'runs/diagnostics/attendance-preview/mantova-additions-3542'
$summary = Get-Content "$root/summary.json" -Raw | ConvertFrom-Json
$i = 1
$key = $summary.steps[$i - 1].document_key
.venv\Scripts\python.exe $cli --workspace runs/.workspace.sqlite --dry-run --adjudication runs/diagnostics/attendance-preview/mantova-visual-3542/adjudication.json --sources runs/sources --expected-count 6 --document-key $key --output "$root/recheck-$i"
```

Atteso: `DRY_RUN_VERIFIED`, added=6, removed=0, rollback=ROLLED_BACK,
explorer_events=6. Solo dopo tale esito, applicazione puntuale:

```powershell
$bundle = "$root/recheck-$i/bundle.json"
$digest = (Get-Content $bundle -Raw | ConvertFrom-Json).digest
.venv\Scripts\python.exe $cli --workspace runs/.workspace.sqlite --apply $bundle --approve-digest $digest --output "$root/live-$i"
```

Fermarsi su exit code non zero; non passare al documento successivo. Senza
scritture concorrenti gli esiti attesi sono APPLIED alle revisioni 3543, 3544,
3545, sempre added=6 e removed=0. I bundle già preparati in `step-1`, `step-2`,
`step-3` sono stati provati esattamente a queste revisioni di partenza.

Rollback in ordine inverso: verificare la revisione corrente dopo ciascuna
operazione, impostare `$i` al documento da ripristinare e `$revision` a quella
revisione (senza altre scritture, 3545, 3546, 3547):

```powershell
.venv\Scripts\python.exe $cli --workspace runs/.workspace.sqlite --rollback "$root/live-$i/backup.json" --expected-revision $revision
```

La revisione resta monotona. `--expected-revision` consente un rollback dopo
operazioni su altri documenti, ma richiede snapshot e fonti del documento
ancora esattamente uguali al backup post-applicazione. Senza l'opzione vale
solo la revisione originale di applicazione. Un backup senza `result.json`
non dimostra che il commit sia avvenuto; conta lo stato effettivo verificato.

Tutti i comandi: exit 0 successo, exit 1 fallimento, INFO e heartbeat su stderr,
riepilogo breve su stdout; `--json` abilita l'output strutturato. Il vecchio
schema Ragusa con `--guard` separato resta leggibile; il nuovo schema
`nursind.documentary_visual_batch.v1` contiene già la prova duplicati e non
accetta `--guard`. Entrambi ricontrollano i duplicati nel Workspace corrente.

## Trascrizione PDF indipendente e copia duplicata

`nursind.documentary_pdf_transcription.v1` ammette una trascrizione verificata
anche quando il parser non ha prodotto tutte le occorrenze. Richiede prove
sigillate, identità PDF, rendering identici delle due pagine duplicate,
baseline correnti e locatori documentali verificati. Il rappresentante è
deterministico; l'altra pagina è una guardia transazionale, non una seconda
destinazione. Nessuna revisione AI/manuale viene simulata o sostituita.

Il pilot autorizzato delle 39 occorrenze è stato applicato una sola volta
alla revisione LIVE 3561, dopo dry-run con rollback verificato: 39 aggiunte,
zero rimozioni, zero modifiche preesistenti. Documento duplicato e sue fonti
confrontati integralmente con la copia precedente, invariati. I 37 test
mirati del writer sono passati. La pagina resta `REVIEW_REQUIRED`.

Prove locali sotto
`runs/diagnostics/attendance-preview/weekday-selective-replay/admission-39/`:
`dry-run/summary.json`, `live/result.json`, `live/backup.json` e
`live/postconditions.json`. Il bundle applicato non va rieseguito.
Il comando di rollback esistente accetta `live/backup.json`; una revisione
successiva richiede `--expected-revision` e snapshot/fonti ancora identici.

Verifica browser della versione pubblicata: tutte le 39 date/ore/direzioni
sono nell'elenco e il dettaglio riporta `documentary_verified`; la copia
duplicata non ha eventi. Limite UI rilevato: etichetta generica
"Estrazione euristica" nell'elenco e overlay disattivato per layout diverso.
Non dichiarare verificata la sovrapposizione PDF su questa versione.
