# Integrare le lacune di un lotto

Dalla radice del repository, con l'ambiente Python attivo:

```powershell
$lotto = "runs/Blocco 2-input/2_LA SPEZIA/artifacts"
python src/scripts/integration.py export --artifacts $lotto --out revisione.json
python src/scripts/integration.py validate integration.csv --artifacts $lotto
python src/scripts/integration.py ingest integration.csv --artifacts $lotto
```

Il punto di ingresso Python è `src/scripts/integration.py`, su tutte le piattaforme.
La directory predefinita è `artifacts` nella directory corrente. Senza `--out` o `--json`, export salva `<artifacts>.integration-export.json` accanto alla directory artifacts e stampa un riepilogo. Usare `--json` per il JSON completo su stdout (anche insieme a `--out`).

Per ogni pagina ammessa, aprire il PDF indicato da `pdf_ref` alla pagina `page.page_no`.
Consultare `daily_rows`, `period`, `row_dates`, `protected_events`, `candidates`,
`engine_conflicts`, `validation` e `page.quality_reasons`. Ogni candidato conserva
le motivazioni e le coordinate disponibili. Le date con `weekday_mismatch` sono dubbie.
Preferire gli identificativi in `open_targets` e consultare il loro tipo in `targets`.
Per lacune non censite usare i riferimenti di riga e le estensioni descritte sotto.
La provenienza e la classificazione corrente delle proposte già registrate sono in `history`.

## CSV dell'agente

Una riga per elemento, intestazione obbligatoria. Copiare esattamente i primi tre riferimenti
dall'export. Per esempio, sostituendo i segnaposto con i valori della pagina:

```csv
page_ref,revision,target,date,time,direction,bbox
docs/card.json#p11,<revision>,event:<id>,2020-11-12,14:00,U,
docs/card.json#p12,<revision>,date:<id>,2020-11-13,,,"[24,60,92,76]"
docs/card.json#p13,<revision>,period:<id>,2020-11,,,
```

- `event` richiede data ISO, ora `HH:MM` e verso `E` o `U`. È ammessa anche la mezzanotte di fine giornata (`24:00`).
- `date` identifica la data della riga. `period` identifica il mese e l'anno della pagina.
- La colonna `bbox` è facoltativa. Quando presente, contiene un array JSON di quattro coordinate nelle unità del layout, in ordine x0, y0, x1, y1.
- Per associare una timbratura sfuggita al parser a una riga esistente, usare `new-event:<row_ref>:<slot>` con un riferimento in `row_refs` e uno slot positivo distinto per timbratura. Per una riga giornaliera completamente mancante, proporre `row-date:YYYY-MM-DD` e usare `new-event:row-date:YYYY-MM-DD:<slot>` per i suoi eventi. Se più righe esistenti hanno la stessa data, usare il riferimento esplicito.
- La colonna facoltativa `depends_on` indica il target padre (preferito) o l'identificativo di una proposta. Le righe possono apparire in qualsiasi ordine. Un evento può omettere la data quando è determinabile univocamente dal padre o dalla riga protetta.
- Omettere i casi ancora dubbi. Una data da sola documenta la data effettiva. Per conteggiare una timbratura mancante occorre fornire anche la sua riga evento.

## Validazione, storico e consegna

Il servizio rilegge gli artefatti pubblicati del lotto sotto il lock di Extract Events.
Accetta nuove integrazioni solo su `PARTIAL` e `AMBIGUOUS`.
`validate` esegue gli stessi controlli di `ingest`; solo quest'ultimo registra atomicamente le proposte accettate in `integration/history.json`.
Il comportamento predefinito è parziale: le proposte valide sono persistite, quelle invalide sono rifiutate con una motivazione, i duplicati identici e i valori ridondanti sono ignorati. Una proposta dipendente da una proposta rifiutata non viene accettata. Con `--strict`, un rifiuto blocca la persistenza dell'intero CSV e restituisce codice 1; duplicati e ridondanze non bloccano. In modalità parziale il codice 0 indica che il batch è stato valutato, non che tutte le righe siano valide: leggere `counts`, `rejected` e `persisted` in `report.json` (o usare `--json`).
Entrambi i comandi producono `report.json`, `accepted.csv`, `rejected.csv` e `skipped.csv` in `<nome-csv>.report` (oppure `--report-dir`). Il CSV rifiutato può essere corretto e ripresentato. In modalità strict, accepted.csv indica le proposte valide, non necessariamente persistite.
L'export memorizza le revisioni offerte all'agente in `integration/revisions.sqlite`. Se il parser è cambiato, le proposte vengono rivalutate usando il contesto esportato e l'identità del PDF: revisioni sconosciute o identità cambiata/non verificabile sono rifiutate. I problemi strutturali (CSV illeggibile, artefatti incoerenti, lock o scrittura fallita) restano bloccanti.

A ogni export e a ogni nuova consegna, le proposte vengono confrontate con il parser corrente.
`active` identifica una lacuna ancora integrabile; `redundant` significa che il parser
ha risolto lo stesso elemento; `conflicting` indica un'incompatibilità o la perdita
del riferimento alla lacuna. Lo storico conserva i valori accettati, la revisione e l'ora di ingestione.

`crea_consegna.py` usa le timbrature attive nel normale abbinamento e conteggio, applicando
anche a queste il filtro mezzanotte. Per i lotti integrati, `integrazioni.json` registra
date, eventi, stato e copertura al momento della consegna. In `copertura_file.csv`,
`eventi_parser` e `eventi_integrati` compongono il totale prima del filtro.

Entrambe le coperture usano tutte le pagine di `pages.csv` come denominatore. Il numeratore
del parser comprende le pagine chiuse (`COMPLETE`, `EMPTY_VALID`, `NON_ATTENDANCE`).
Quello effettivo aggiunge le pagine per cui tutte le lacune censite sono risolte e ogni
motivazione è riconducibile a candidati, segnali orari, conflitti localizzati o eventi
scartati per periodo mancante che trovano riscontro nelle integrazioni. Se restano
problemi di riconoscimento o validazione, gli eventi integrati possono contribuire alla
consegna anche quando la pagina resta aperta.


## Creare un pacchetto di revisione per un agente

Dalla radice del repository, dopo Extract Events:

```powershell
python src/scripts/integration.py create-review --run "runs/Blocco 2-input" --lot "2_LA SPEZIA" --limit 20 --out "reviews/test-001"
```

Omettere --lot per tutta la run; omettere --out per usare la review persistente
`runs/<blocco>/reviews`. Ogni esecuzione aggiunge soltanto pagine non già presenti,
anche di altri lotti. I CSV compilati, le istruzioni e le pagine esistenti non vengono
sovrascritti. `--limit` è globale e conta solo le nuove pagine esportate in questa
esecuzione. `--out` permette di usare una review alternativa, inizializzata o esistente. La selezione automatica comprende
solo PARTIAL e AMBIGUOUS non già completamente recuperate. I lotti
incompleti e le pagine non esportabili sono riportati in manifest.json
e nel riepilogo sintetico della CLI (JSON completo con `--json`).

La review contiene AGENTS.md, manifest.json e una cartella per lotto
(`<nome-lotto>/`) con integration.csv, pages/ e context/, direttamente nella review.
I lotti annidati mantengono il loro percorso relativo. Le review esistenti conservano
i percorsi già registrati nel manifest. Le vecchie cartelle review-<id> non sono
migrate automaticamente; possono essere riaperte con --out e restano intatte. Ogni PDF ha
una sola pagina originale; il manifest collega il PDF al page_ref e alla
revisione reali. Il JSON associato contiene tutte le estrazioni protette,
i candidati, i riferimenti e lo storico della pagina. Il CSV ha già la
stessa intestazione accettata da validate e ingest. Non serve convertire
gli identificativi e non si deve consegnare revisions.sqlite all'agente.

Il recupero PDF usa l'identità documentale e il download Drive/archivio
del Page Inspector, oppure il percorso locale degli artefatti. Richiede
l'impronta SHA-256 dell'estrazione originale e verifica i byte prima di
esportare. Non sostituisce un PDF mancante o non verificabile con una
ricostruzione e non effettua ricerche per solo nome. Per sorgenti legacy
senza hash occorre prima aggiornare gli artefatti documentali. Può essere
necessaria l'autenticazione Google Drive già usata dalla pipeline.

Per scegliere manualmente una o più pagine, passare --page con il page_ref
esatto ottenuto da `python src/scripts/integration.py export` (anche più volte). È possibile
ampliare una review esistente senza sovrascrivere i CSV:

```powershell
python src/scripts/integration.py add-page --review "reviews/test-001" --lot "2_LA SPEZIA" --page "docs/card.json#p11"
```

Usare il riferimento effettivo, non l'esempio. L'aggiunta manuale rimane
limitata agli stati PARTIAL e AMBIGUOUS. Le pagine già presenti vengono
ignorate. Il manifest mantiene la revisione originale di ogni pagina.

Consegnare all'agente la cartella e chiedere di seguire AGENTS.md. I PDF
contengono dati del personale: conservarli e condividerli soltanto in
ambienti autorizzati. Non pubblicare la review su GitHub.

Per validare e importare, usare il CSV e il percorso artifacts indicati
in manifest.json -> lots per ciascun lotto, tramite i comandi esistenti.
La CLI validate/ingest rivaluta le proposte rispetto agli artefatti
correnti; la limitazione alle pagine del manifest è un'istruzione per
l'agente, non un nuovo vincolo di autorizzazione del servizio di ingestione.

### Monitorare il progresso della review

`create-review` e `add-page` mostrano automaticamente su stderr i lotti in corso,
la lettura del catalogo, l'analisi delle evidenze, la persistenza delle revisioni SQLite,
il recupero dei PDF, le singole pagine esportate, gli errori e i tempi delle fasi.
Il riepilogo finale è sintetico; usare `--json` per il risultato completo su stdout. Usare `--verbose` per il logging di debug, senza stampare gli artefatti completi.
Il limite delle pagine riguarda l'esportazione dei PDF: prima di selezionarle viene
comunque costruito il catalogo completo del lotto.

La selezione con `--lot` accede direttamente agli artefatti del lotto; senza `--lot`
la ricerca avviene una sola volta e non entra nelle cartelle artifacts o reviews.
Gli errori di esportazione riportano fase, tipo e messaggio dell'eccezione nel log
 e nel manifest. Il recupero dei PDF Drive è indicato separatamente.

## Workspace-wide validation and ingest

```powershell
python src/scripts/integration.py validate --review "runs/Blocco 2-input/reviews"
python src/scripts/integration.py ingest --review "runs/Blocco 2-input/reviews" --lot LATINA
```

The manifest is operator-controlled; only exact page_ref/revision pairs assigned to the selected lot are accepted. Keep a trusted copy of the manifest; this is a scope check, not a cryptographic signature or a sandbox for an untrusted process. Without --review, the existing explicit CSV/artifacts mode is retained for operator use. Strict mode is atomic per lot, not across the whole workspace. Reports default to reviews/ingest-reports/validate or ingest, with per-lot subdirectories identified by the report. Correct rejected rows in the original lot CSV and rerun; already accepted rows are ignored. When a parsed manifest exists, validation and review use its published integration context and refuse stale parsed generations. Legacy lots without parsed retain their old catalogue. Existing target IDs are unchanged.


## Review distribuita (ZIP per chat)

Usare la CLI dedicata dalla radice del repository:

```powershell
$run = "runs/Blocco 2-input"
$reviewRoot = Join-Path $run "reviews/distributed"

# Creare una review semantica nuova e suddividerla per lotto e carico.
python src/scripts/review.py generate --run $run --lot LATINA --max-pages 30 --budget 30

# In alternativa: suddividere una review gia esportata, senza riesportare PDF.
# Sostituire il percorso con quello che contiene manifest.json.
python src/scripts/review.py split --run $run --review "$run/reviews" --max-pages 30 --budget 30

# ZIP da distribuire (uno per chat).
Get-ChildItem "$reviewRoot/batches" -Recurse -Filter "*.zip"

# Copiare nella cartella comune i CSV restituiti, senza rinominarli.
New-Item -ItemType Directory -Force "$reviewRoot/submissions" | Out-Null

python src/scripts/review.py status --run $run
python src/scripts/review.py collect --run $run --validate-only
python src/scripts/review.py collect --run $run

# Aggiornare la semantica per ogni lotto interessato.
$lot = "$run/LATINA/artifacts"
python src/scripts/merge_integrations.py --artifacts $lot
python src/scripts/filter_effective.py --artifacts $lot

# Solo quando si e pronti a una nuova tornata sulle lacune residue:
python src/scripts/review.py retry --run $run --lot LATINA
```

Generate e retry creano una nuova review con contesto aggiornato; usare split
per riprendere la stessa review senza duplicare le assegnazioni gia create.
Non lanciare una nuova tornata sullo stesso lotto mentre le chat precedenti
stanno ancora lavorando. Retry rilegge le lacune attraverso lo snapshot
corrente: non forza la chiusura di pagine generiche ancora aperte. Le pagine
non esportabili restano nel manifest della review e sono segnalate dalla CLI.

Il limite max-pages e un massimo rigido di pagine per batch; budget e una
stima del carico basata sullo stato e sul numero di target aperti, non una
stima di token. Le pagine sono ordinate per documento e numero originale;
un documento lungo puo essere diviso. Non vengono mischiati lotti diversi.
Omettere --lot per tutti i lotti. --limit limita le pagine esportate nella
nuova review. Per uno ZIP gia esportato, non serve rigenerare OCR o parser.

Ogni ZIP contiene manifest, batch.json, istruzioni, PDF, contesti e un CSV
vuoto con nome univoco. Chiedere alla chat di restituire quel CSV con lo
stesso nome esatto, anche se vuoto. Non accettare manifest riscritti dalle
chat: collect usa esclusivamente il manifest locale controllato dall'operatore.
I nomi sconosciuti sono segnalati; --inbox permette di indicare una cartella
alternativa contenente solo i CSV da importare.

Collect invoca il normale submit_workspace, con autorizzazione della coppia
page_ref/revision e contratto ancorato quando richiesto. Le proposte valide
sono persistite atomicamente per submission nello storico ufficiale
integration/history.json del lotto; i CSV delle chat non sono lo storico.
Le proposte rifiutate non bloccano le altre. Il report per ogni tentativo
contiene accepted.csv, rejected.csv, skipped.csv e report.json; i byte del
CSV e i report sono conservati in batches/<batch-id>/attempts/.
Le ricevute per digest e modalita evitano di reimportare lo stesso CSV;
un CSV corretto con lo stesso nome e contenuto diverso viene rivalutato.
Un errore strutturale puo essere ritentato. Non sovrascrivere i manifest
locali. I duplicati sono comunque riconosciuti dal servizio di ingestione.

Status distingue PENDING, VALIDATED, INGESTED, PARTIAL ed ERROR. INGESTED
significa che la submission e stata elaborata senza rifiuti, non che tutte
le pagine sono semanticamente complete. Non e un monitoraggio delle chat.
I report distinguono il numero di proposte persistite e rifiutate.
Usare --json per il risultato strutturato. Il registro e locale, fuori
dagli artifacts; non pubblicare ZIP, CSV, contesti o report su GitHub.

Se split viene interrotto, rilanciarlo con gli stessi parametri: conserva i batch
completati e riprende le cartelle incomplete con manifest coerente. Un batch e
pubblicato solo quando batch.json viene scritto dopo lo ZIP. Distribuire solo
gli ZIP dei batch elencati da status; non cancellare le cartelle gia pubblicate.
