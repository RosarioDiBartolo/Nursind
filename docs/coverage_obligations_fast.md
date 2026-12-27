# Acceleratore isolato Coverage Obligations: stessa policy e stesso journal

## Problema misurato e modifica

Il census originale rev3505 stava lavorando a circa 2,2 pagine/s, pari a
circa 455 ms/pagina complessivi, con CPU host 24%, disco C queue 0 e 23 GB
RAM disponibile. Non e un profilo per fase: una parte del tempo resta
SQLite, decompressione dei trace/replay, fingerprint canoniche, costo dei
singoli item e commit. Non si stima un nuovo tempo globale dal solo test
sintetico.

Nel loop `analyze_items`, ogni richiesta atomica richiama
`adapter.decide`, che ricostruisce i candidati `ocr_recovery_policy`
scorrendo l'intero layout, la valutazione pagina e le bbox dei token.
Con molte celle, questo crea lavoro ripetuto O(parole x richieste). Il
runner isolato memoizza soltanto le stesse funzioni pure sugli stessi
oggetti immutabili della pagina esatta, e riusa il cache manifest gia
previsto da `analysis.exact_page`, chiave revisione/lot (max 64 chiavi).
Resta la verifica del fingerprint pagina/layout/predecessore. Cache
candidate/bbox/eligibility distrutta a fine pagina; chiamate con
argomenti diversi delegano alle funzioni originali. Nessun salto dei
rami di decide, ne delle eccezioni/hold.

Il modulo originale `coverage_obligations.py`, gli altri producer e
l'adapter non sono modificati. Il wrapper installa le sole sostituzioni
locali durante `analyze_items` nel processo seriale isolato e le ripristina
in finally. L'intero census, ordinamento, assegnazione queue/alias, writer,
policy_digest, seal, summary e commit restano nel `cov._run` originale.
La CLI richiede lo stesso journal full esistente; non crea un secondo
journal di produzione o un secondo writer.

### Verifica e benchmark

14/14 test mirati passati, compresi i test producer originali, tutte le
casistiche sintetiche di decide, cache su distinto oggetto layout,
identita dei byte compressi, conservazione eccezioni e gate mismatch.
Fixture 600 parole, 300 richieste token e 150 slot vuoti:
2,3046s legacy vs 0,1824s cached (12,63x sul componente); output
compresso identico. Valutazione policy 300->1, bbox 91.200->600,
eligibility 450->1. Non e un benchmark sull'intero census.

Il runner espone un ulteriore gate di parita sulle prime 8 pagine Analyze
esatte nuove (non rilegge pagine del checkpoint per il solo benchmark),
confronta il risultato originale e cached e i byte serializzati; se
l'originale solleva ValueError/TypeError/KeyError, confronta tipo e
messaggio. Un mismatch solleva RuntimeError (non catturato come HOLD) e
aborta la transazione corrente prima di registrare la pagina errata. La
parita e le metriche cache sono INFO, su stderr, non alterano il report
producer. Il heartbeat originale resta attivo. Non assumere che 8 pagine
rappresentino il corpus: si conserva sempre il checkpoint e si verifica
la velocita effettiva.

## Continuazione operativa

Verificare che **solo** il coordinatore originale della census sia stato
fermato e sia effettivamente terminato, e che il suo ultimo checkpoint
sia durabile. Non fermare altri processi. Non avviare concurrenti: il
nuovo runner ha lease fast-resume ma l'originale non conosce quella lease.
`--exclusive-confirmed` attesta la verifica manuale del coordinator.
Nessun nuovo OCR, nessun edit canonical, nessuna modifica al producer seal.

Comando esatto nella radice:

```powershell
.venv\Scripts\python.exe src/scripts/coverage_obligations_fast.py --revision 3505 --out runs/diagnostics/coverage-obligations-v1/full.sqlite --seal-id 6542458eba5cf6364448713cfa626bf44e15b43dd53da319405034e2c05735d6 --visual runs/diagnostics/visual-coverage-v1-rev3505/all.sqlite --replay runs/diagnostics/global-parser-replay/b1.sqlite --replay runs/diagnostics/global-parser-replay/b2.sqlite --verify-pages 8 --exclusive-confirmed
```

Stored producer seal 3aac4dc0407ebd4937f189c9459d261082aac3ebf208fa7bfbcd70e38d352cee,
revision 3505, full both blocks, prior historical digest
672069a63fefb0d1bc841b2770315b4f8fd5f5471ae0d5b9ff97dbaf196bacc7.
La CLI verifica previamente il seal e lascia che l'originale ricalcoli
input seal e receipt inventory. Qualsiasi mismatch resta un blocco:
non sostituire il seal o cancellare le ricevute. Stessi commit ogni
50 pagine, queue+page atomicamente nella transazione originaria.
Usare `--json` per l'intero summary, `--verbose` per log estesi.
Misurare la velocita sulla fase reconcile dopo ripristino checkpoint,
non sul tempo di startup/index/8 verifiche. Tornare al runner originale
solo sotto nuova verifica di esclusivita; stessi input e seal.

## Possibile disaccoppiamento della revisione congelata (non implementato)

Valutazione dimensioni senza copia: Workspace 34,87 GiB, WAL quasi zero
alla misura; geometry .10 GiB, visual .70, replay B1/B2 4,18/1,97 GiB,
Analyze B1/B2 2,56/2,05 GiB, prior index .17: input totali circa 46,60
GiB. Se il Workspace live deve evolvere prima della chiusura del census,
un backup SQLite esatto rev3505 (circa 34,87 GiB aggiuntivi, non raw copy
di un database attivo con WAL) potrebbe isolare il lavoro, mantenendo
tutti gli altri artefatti sigillati immutabili. Non e stato copiato nulla.

L'audit finale accetta gia `--workspace PATH`: un backup nello stesso
parent `runs` mantiene risoluzione di `sources` e diagnostics; identity
audit e seal degli input non dipendono dal nome file. Il census invece
deriva `.workspace.sqlite` da `--runs`. Possibile configurazione,
prima verificata e solo su autorizzazione: micro-root congelato con il
backup nominato `.workspace.sqlite`, junction NTFS della diagnostics
originale (risoluzione path deve essere identica, writer singolo sullo
stesso full.sqlite), geometry sidecar immutabile collegato, sources
originali. Il producer calcola il seal da revisione, geometry metadata,
analysis jobs, visual/replay seal e history digest, non dal percorso DB.
Se il refresh storico risolve i receipt agli stessi percorsi assoluti,
il seal deve coincidere; altrimenti stop e non cambiare il seal.
Conservare receipt SHA/quick_check, revisione fonte prima/dopo backup,
nessuna mutazione dei sidecar. Evitare nuova scansione e backup finche
il carico non lo giustifica.

Opzione a costo minore nell'immediato: simulazione circoscritta
alle esatte pagine/documenti verificati con contratti protected-scoped
gia disponibili; non dipende dal completamento del census globale e non
autorizza alcuna pubblicazione indiscriminata.
