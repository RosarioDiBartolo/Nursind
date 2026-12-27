# Registro dei blocchi per Analyze — contratto di migrazione futura

**Stato:** progettazione, non attivata. Il coordinatore Scan → Collect → Analyze iniziale supporta solo gli scope `Blocco 1` e `Blocco 2-input`. Non deve simulare il supporto di un nuovo nome né modificare la policy dei job in corso. Questo contratto serve a generalizzare la selezione senza introdurre un secondo catalogo operativo.

## Identità e risoluzione

- Autorità: manifest centrale e `catalog_blocks`/`catalog_lots` del Workspace attivo. `block_id` immutabile è la chiave; `scope` è il percorso dichiarato relativo a `runs`, `name` solo etichetta. L'API e la CLI risolvono un blocco dal catalogo, poi verificano che il percorso del manifest dichiarato e i `workspace_lot` coincidano. Niente discovery ricorsiva, matching fuzzy o inferenza da cartelle processate.
- `scope` deve essere un solo componente relativo, valido anche su Windows, niente `.`/`..`, separatori, drive, nomi dispositivi riservati, NUL, symlink/junction o escaping da `runs`. La validazione dei lotti resta quella del catalogo. Confrontare i lotti tramite join esatto sul catalogo, non tramite LIKE su un nome dinamico (evitare `%`/`_` interpretati come wildcard).
- Aggiungere una tabella di mapping *derivato* `analysis_block_registry(block_id PRIMARY KEY REFERENCES catalog_blocks(id), sidecar_slug UNIQUE COLLATE NOCASE, registry_version, capabilities_json, state)` o equivalente transazionale nello stesso Workspace. Non duplica l'inventario: il catalogo resta unica fonte per scope, nome e lotti.

## Slug e compatibilità storica

- Pin immutabili per gli ID catalogo già esistenti: `Blocco 1` → `blocco-1`, `Blocco 2-input` → `blocco-2-input`. Mantenere in situ tutti gli `analysis.sqlite`, `reanalysis.sqlite`, lock e output regionali correnti. La registrazione di un nuovo blocco non deve rinominare o spostare questi file.
- Per un ID nuovo: `block-` + primi 32 caratteri esadecimali di SHA-256 dell'ID catalogo, ASCII minuscolo, limite fisso. Verificare collisioni anche case-insensitive su Windows e la proprietà del percorso esistente. Collisione o directory già associata a un altro ID → fail closed; risolvere esplicitamente con un nuovo mapping a hash completo. Mai usare un semplice slug del nome umano come identità.
- Tutti i percorsi derivati sono `runs/diagnostics/analyze-documents/<slug>/{analysis.sqlite,reanalysis.sqlite}` e le directory/lock regionali definite per lo stesso `block_id`; verificare path containment assoluto e assenza di junction/symlink. Le query API e CLI risolvono lo slug dal mapping, non lo ricevono da un input libero del browser. Un cambio di nome etichetta non cambia lo slug. Un cambio di scope/path che modifica i page_ref richiede una migrazione protetta separata; non è una rinomina implicita.

## Capability adapters

- `FROZEN_ANALYSIS`: obbligatoria se Extract/Parsed V2 pubblicati, projection inventory e source/layout/predecessor verificabili.
- `GENERAL_LOCAL_REGION_RECOVERY`: opt-in/versionata, solo ROI ammissibili, PDF locali con digest esatto, budget e checkpoint dedup, nessun servizio a pagamento. L'adattatore usa il `block_id`/scope risolto e non enumera directory sconosciute.
- `HISTORICAL_RECEIPTS`: soltanto radici esplicitamente registrate, con schema, produttore e hash verificati; inizialmente aliases B1/B2 esistenti. Un blocco nuovo ha zero sorgenti legacy per default, non ricerca tutte le vecchie directory per nome somigliante. Ricevute di altri blocchi con lo stesso PDF fisico possono essere usate soltanto attraverso una policy cross-scope esplicita che verifica esatta identità fisica e non altera attribuzioni.
- `CENSUS_REUSE`: facoltativa, indipendente dal nome, solo census sigillato compatibile con sorgente/layout/predecessore. In assenza si ricalcola il rilevatore sui layout già OCR, non si rilancia l'OCR integrale.
- `VERIFIED_REANALYSIS`: ledger separato append-only; la capability non implica ammissione di eventi o chiusure gap. Un'eventuale `COMPOSITION_ADMISSION` futura deve avere una policy separata, prove indipendenti e transazione protetta; non viene abilitata dal registro.

## API, job e migrazione

1. Pianificare e validare mapping da catalogo attuale in sola lettura: conteggi, ID, slug, percorsi esatti, capability e conflitti. Bloccare nuovi job se l'attivazione non è esplicita.
2. Attivare il mapping in una singola transazione separata dalle fonti/eventi; verificare il paritetico inventario e gli accessi API B1/B2. Non toccare snapshot, cache o fonti AI/manuali.
3. Nuovo entrypoint di risoluzione unico per analyzer, recovery, reanalysis e API. Il registro è una dipendenza del job nuovo: sigillare `block_id`, scope/catalog witness, slug e capability version nel job/receipt. Una modifica incompatibile richiede un nuovo job/policy mantenendo quelli precedenti immutabili. **Non cambiare la fingerprint dei job B1/B2 esistenti per farli apparire compatibili.** Conservare un percorso di lettura e riesame separato per i job storici.
4. API `/runs/<scope>` esistente continua a risolvere lo scope dal catalogo (link B1/B2 invariati). Nuovi endpoint accettano il `block_id` già risolto e validano appartenenza del `lot/ref`. UI mostra capabilities effettive e HOLD, non un pulsante di recovery se capability assente. Lock per blocco ID, non per nome umano.
5. L'avvio `--through analyze_documents` resta opt-in e non esegue Composition operativa. Per nuovo blocco registrato senza census: Scan/Collect solo le unità mancanti, Extract offline sui PDF raccolti, Parse checkpoint, Analyze; nessuna ripetizione obbligatoria di OCR. Un blocco non registrato viene respinto prima di qualsiasi modifica.

## Gate di accettazione

- B1/B2: path e URL invariati, vecchi job leggibili e sigilli immutati; parità esatta conteggi/pagine/source IDs.
- Due nomi simili, Unicode, maiuscole/minuscole Windows, ID distinti: slug diversi. Collisione deliberata, `%`/`_`, traversal, symlink/junction, path assoluto e blocchi annidati: rifiuto prima delle scritture.
- Nuovo blocco catalogato senza artifact/census/receipt storico: dry-run pianifica solo checkpoint, poi esecuzione fixture offline; nessuna chiamata a root legacy non dichiarata. Nuovo blocco non catalogato: rifiuto.
- Registro cambiato mentre analisi precedente è in corso: job rimane binario storico esatto, nuova policy apre un nuovo job; nessuna confusione fra `COMPLETE_ANALYSIS`, copertura fisica, consegnabilità o pubblicazione.
