# Integrare le lacune di un lotto

Dalla radice del repository, con l'ambiente Python attivo:

```powershell
$lotto = "runs/Blocco 2-input/2_LA SPEZIA/artifacts"
.\nursind integration export --artifacts $lotto --out revisione.json
.\nursind integration validate integration.csv --artifacts $lotto
.\nursind integration ingest integration.csv --artifacts $lotto
```

In alternativa il punto di ingresso multipiattaforma è `python src/scripts/nursind.py`.
La directory predefinita è `artifacts` nella directory corrente. Senza `--out` la CLI stampa il JSON.

Per ogni pagina ammessa, aprire il PDF indicato da `pdf_ref` alla pagina `page.page_no`.
Consultare `daily_rows`, `period`, `row_dates`, `protected_events`, `candidates`,
`engine_conflicts`, `validation` e `page.quality_reasons`. Ogni candidato conserva
le motivazioni e le coordinate disponibili. Le date con `weekday_mismatch` sono dubbie.
Usare solo gli identificativi in `open_targets` e consultare il loro tipo in `targets`.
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
- Solo dove `pdf_row_targets` è vero, l'intera pagina è priva di righe indirizzabili. Usare `pdf:3:date` per la data della terza riga giornaliera visibile e `pdf:3:2` per la sua seconda timbratura, numerando dall'alto e da sinistra a partire da 1. La pagina rimane aperta perché il numero di lacune è sconosciuto.
- Omettere i casi ancora dubbi. Una data da sola documenta la data effettiva. Per conteggiare una timbratura mancante occorre fornire anche la sua riga evento.

## Validazione, storico e consegna

Il servizio rilegge gli artefatti pubblicati del lotto sotto il lock di Extract Events.
Accetta integrazioni su `PARTIAL`, `AMBIGUOUS`, `UNRECOGNIZED` e `UNSUPPORTED`.
Una riga non valida respinge tutto il CSV. Ripetere l'export se è cambiata la revisione.
`validate` esegue gli stessi controlli di `ingest`; solo quest'ultimo registra il lotto di proposte in `integration/history.json`.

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

