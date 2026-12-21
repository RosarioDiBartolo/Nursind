# Integrare le lacune di un lotto

Il flusso AI predefinito usa ora osservazioni documentali `nursind.observations.v2`
e approvazione separata delle revisioni. Vedere [contratto e comandi](agent_observations.md).
Le sezioni CSV seguenti descrivono il percorso contestuale precedente, disponibile
con `generate --legacy-csv` per lotti storici; i batch esistenti restano supportati.

Per lotti Workspace, [anteprima, preparazione e diagnostica S5](refactoring/S5.md)
usano la stessa selezione C5. `prepare` e `generate` recuperano i PDF verificati
dallo store S2. `receive` e `collect` registrano le nuove letture inattive nel
Workspace. Le correzioni diventano operative con l'attivazione esplicita.

Dalla radice del repository, con l'ambiente Python attivo:

```powershell
$run = "runs/Blocco 2-input"
$lotto = "2_LA SPEZIA"
python src/scripts/review.py export --run $run --lot $lotto --out revisione.json
python src/scripts/review.py validate integration.csv --run $run --lot $lotto
python src/scripts/review.py ingest integration.csv --run $run --lot $lotto
```

Il punto di ingresso Python è `src/scripts/review.py`, su tutte le piattaforme.
Per export, validate e ingest diretti indicare sempre --run e --lot; un CSV manuale appartiene a un solo lotto. Senza `--out` o `--json`, export salva `<artifacts>.integration-export.json` accanto alla directory artifacts e stampa un riepilogo. Usare `--json` per il JSON completo su stdout (anche insieme a `--out`).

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

Il servizio rilegge gli artefatti pubblicati del lotto sotto il lock del parser.
La politica condivisa considera lo stato originale e le riclassificazioni manuali
correnti: pagine chiuse rifiutano nuove proposte, pagine riaperte consentono
aggiunte senza autorizzare la modifica di entita protette.
`validate` esegue gli stessi controlli di `ingest`; solo quest'ultimo registra atomicamente le proposte accettate in `integration/history.json`.
Il comportamento predefinito è parziale: le proposte valide sono persistite, quelle invalide sono rifiutate con una motivazione, i duplicati identici e i valori ridondanti sono ignorati. Una proposta dipendente da una proposta rifiutata non viene accettata. Con `--strict`, un rifiuto blocca la persistenza dell'intero CSV e restituisce codice 1; duplicati e ridondanze non bloccano. In modalità parziale il codice 0 indica che il batch è stato valutato, non che tutte le righe siano valide: leggere `counts`, `rejected` e `persisted` in `report.json` (o usare `--json`).
Entrambi i comandi producono `report.json`, `accepted.csv`, `rejected.csv` e `skipped.csv` in `<nome-csv>.report` (oppure `--report-dir`). Il CSV rifiutato può essere corretto e ripresentato. In modalità strict, accepted.csv indica le proposte valide, non necessariamente persistite.
Le proposte CSV con origine predefinita `ai_integration` applicano sempre
`semantic-anchored-v1`, anche tramite Validate/Ingest diretti: una nuova entita
senza posizione verificabile e rifiutata. Un candidato noto puo ereditare la
posizione dall'evidenza; una data di riga fisica puo ereditarla dalla riga.
Eventi nuovi, righe sintetiche e periodi richiedono un ancoraggio esplicito.
La colonna bbox resta facoltativa quando viene fornito un altro ancoraggio
oppure quando e ammessa l'ereditarieta. Le coordinate CSV si riferiscono al
layout upright verificato. Le proposte AI richiedono la revisione corrente.

`--origin manual_integration` identifica un inserimento umano esplicito e
conserva il contratto operatore precedente. Non usarlo per importazioni AI.
Collect mantiene il contratto ancorato obbligatorio per i propri batch.
Lo storico accettato non viene riscritto o invalidato da questo cambiamento.
Per osservazioni nelle coordinate del PDF, anche senza OCR utilizzabile,
usare JSON `nursind.observations.v1`: non e un percorso per materializzare
entita correttive e mantiene distinta la validita spaziale da quella semantica.

L'export memorizza le revisioni offerte all'agente in `integration/revisions.sqlite`. Per inserimenti umani, se il parser è cambiato, le proposte vengono rivalutate usando il contesto esportato e l'identità del PDF: revisioni sconosciute o identità cambiata/non verificabile sono rifiutate. I problemi strutturali (CSV illeggibile, artefatti incoerenti, lock o scrittura fallita) restano bloccanti.

A ogni export e a ogni nuova consegna, le proposte vengono confrontate con il parser corrente.
`active` identifica una lacuna ancora integrabile; `redundant` significa che il parser
ha risolto lo stesso elemento; `conflicting` indica un'incompatibilità o la perdita
del riferimento alla lacuna. Lo storico conserva i valori accettati, la revisione e l'ora di ingestione.

`crea_consegna.py` usa le timbrature attive nel normale abbinamento e conteggio, applicando
anche a queste il filtro mezzanotte. Per i lotti integrati, `integrazioni.json` registra
date, eventi, stato e copertura al momento della consegna. In `copertura_file.csv`,
`eventi_parser` e `eventi_integrati` compongono il totale prima del filtro.

Entrambe le coperture usano tutte le pagine di `pages.csv` come denominatore.
Il contratto [stati funzionali](functional_page_state.md) distingue READY,
REVIEW_REQUIRED, BLOCKED, EXCLUDED e CLOSED_WITH_LIMITATIONS in Parsed ed
Effective. Le etichette documentali originali restano per audit. Gli eventi
semanticamente validi contribuiscono alla consegna anche se la pagina richiede
ancora revisione. La selezione delle nuove Review usa la generazione Effective
corrente, altrimenti Parsed, e ammette solo REVIEW_REQUIRED.

## Review per lotto: modalit? CSV legacy

Il flusso AI usa esclusivamente i batch locali del lotto, con Parsed Documents aggiornato.

```powershell
$run = "runs/Blocco 2-input"
python src/scripts/review.py generate --legacy-csv --run $run --lot LATINA --max-pages 30 --budget 30
Get-ChildItem "$run/LATINA/review/batches" -Recurse -Filter "*.zip"

# Salvare ogni CSV restituito nella cartella del suo batch, con il nome originale.
python src/scripts/review.py status --run $run --lot LATINA
python src/scripts/review.py collect --run $run --lot LATINA --validate-only
python src/scripts/review.py collect --run $run --lot LATINA
python src/scripts/merge_integrations.py --run $run --lot LATINA
python src/scripts/filter_events.py --run $run --lot LATINA

# Nuova tornata sulle lacune residue: stesso comando, nuovi numeri.
python src/scripts/review.py generate --legacy-csv --run $run --lot LATINA
```

Layout canonico:

```text
LATINA/
  artifacts/
  review/batches/
    generation-report.json
    batch_LATINA_1/
      batch_LATINA_1.zip
      manifest.json
      batch.json
      batch_LATINA_1.csv      # solo dopo il ritorno dell'agente
      attempts/<id>/
        batch_LATINA_1.csv
        attempt.json
        accepted.csv
        rejected.csv
        skipped.csv
        report.json
```

Il nome progressivo è distinto dall'identificativo tecnico nel batch.json.
Un batch pubblicato non viene sovrascritto; quelli interrotti prima del commit
marker non sono distribuibili e il loro numero non viene riutilizzato.
I PDF originali a pagina singola e
i contesti sono conservati nello ZIP, non in copie permanenti separate.
Il recupero PDF usa l'identità documentale e verifica SHA-256; nessun PDF
ricostruito viene usato come sorgente.

Omettere --lot per tutti i lotti. --limit limita globalmente le pagine esportate;
--page permette di selezionare riferimenti esatti (richiede --lot). max-pages
è il limite rigido, budget una stima del lavoro per pagina. Le pagine assegnate
a un batch non ancora importato non vengono riassegnate sulla stessa revisione.
Dopo collect e merge, generate rilegge lo snapshot e crea batch per le lacune
residue, incluse quelle di batch parzialmente importati. Non occorre un comando
retry separato. Gli errori di esportazione sono nel generation-report.json.

Il CSV vuoto esiste inizialmente solo nello ZIP: il file omonimo accanto allo ZIP
indica una risposta ricevuta. Collect usa soltanto il manifest locale, verifica
lotto, revisione e ancoraggio semantico, archivia i byte ricevuti e invoca
il servizio di integrazione. Le proposte accettate sono persistite atomicamente
per batch; --strict blocca il batch se una proposta è rifiutata. Una nuova
submission con lo stesso nome ma contenuto diverso viene rivalutata. I report
e la ricevuta sono nello stesso tentativo, senza un secondo registro.
Lo storico ufficiale include batch_id per le nuove integrazioni AI. Merge
legge esclusivamente lo storico, mai i CSV delle review.

Status distingue PENDING, VALIDATED, PARTIAL, INGESTED ed ERROR per il CSV
attualmente presente; INGESTED non significa che tutte le pagine siano
semanticamente complete. Un CSV restituito con sola intestazione può essere
importato senza risolvere lacune. Usare --json per l'output strutturato.
Non pubblicare ZIP, contesti, CSV o report su GitHub.

Il precedente layout centralizzato e i comandi create-review, add-page, split,
retry, generate_review.py e --review sono rimossi. Rigenerare i vecchi batch;
gli artefatti operativi e lo storico delle integrazioni non devono essere eliminati.
I sottocomandi export, validate e ingest di review.py sono riservati alle operazioni dirette dell'operatore, mentre
le risposte AI vanno sempre acquisite con review.py collect.

### Performance collect

Per ogni lotto, collect apre il catalogo e l'indice degli eventi protetti al primo CSV da elaborare e li riusa per i successivi. Mantiene il lock degli artefatti fino alla fine del lotto; ogni CSV valido viene comunque registrato atomicamente nel suo tentativo e le nuove integrazioni diventano visibili ai batch successivi solo dopo il commit dello storico. `--validate-only` non modifica lo storico e valuta ogni CSV rispetto allo storico persistito. Se tutti i batch sono già elaborati, il catalogo non viene caricato.

### Performance generate

Generate carica e verifica i documenti canonici una volta per lotto, riusa lo snapshot per i contesti e filtra le pagine prima di recuperare i PDF. Apre ogni PDF sorgente una volta per gruppo documentale e produce i batch progressivamente: le coppie PDF/JSON sono scritte direttamente nello ZIP, senza workspace di esportazione o rilettura dei contesti. Il limite di memoria dei payload esportati è un batch più una pagina; il catalogo resta in memoria durante il lotto. La cache temporanea dei PDF remoti resta necessaria per il recupero verificato. Il formato e l'autorizzazione dei batch non cambiano.


## Riconciliazione di evidenze obsolete

Lo storico accettato resta immutato. Snapshot e merge aggiungono esiti separati
per sorgente (source_status), posizione (spatial_status), contesto semantico
(semantic_status) e conflitti (conflict_reasons). Sono valutazioni rispetto al
parser corrente, non dichiarazioni che un valore letto sul PDF sia errato.

Un'osservazione nelle coordinate del PDF resta pending dopo un cambio OCR se
il digest della stessa pagina sorgente rimane verificabile. Un ancoraggio del
layout cambiato/non verificabile richiede nuova verifica. Il target sintetico
row-date/new-event non basta a mantenere attiva un'aggiunta priva di posizione
verificabile sul nuovo contesto. Le dipendenze da genitori non piu attivi non
possono creare nuovi eventi. Le integrazioni sospese diventano conflicting nel
report; restano nello storico con valori e ancoraggi originali. Anche gli
inserimenti manuali legacy senza digest/posizione richiedono verifica prima del
replay su una diversa revisione; sul contesto originale mantengono il contratto
manuale. Le osservazioni non applicano mai correzioni automaticamente.

Dopo l'aggiornamento rieseguire merge_integrations e filter_events prima dei
conteggi. Inspector e consumatori rifiutano le generazioni con il vecchio
algoritmo di riconciliazione e richiedono il merge corrente.
