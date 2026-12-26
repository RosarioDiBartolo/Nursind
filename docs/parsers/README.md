# Guida ai parser delle timbrature

Apri [index.html](index.html) in un browser. La guida funziona offline e usa i
[documenti sintetici di test](../../tests/fixtures/parsers/). Ogni parser ha una
cartella con il suo `guide.json` e i file `*.case.json`. Dove presenti, i
campioni TXT preesistenti verificano anche la scelta del parser.

La pagina ricostruisce il testo e, nei casi tabellari, le posizioni orizzontali
che il parser riceve dopo `extract_documents`. Il verde indica una posizione
riportata dal codice. Quando il fallback conosce soltanto la riga, la vista
segnala il candidato sulla riga intera. Le note sui periodi e sugli scarti
spiegano le regole, mentre gli eventi e le decisioni vengono dall'esecuzione della
pipeline sui campioni. La logica condivisa per il nominativo è quella usata dal
mapping e viene eseguita separatamente dall'estrazione degli eventi.

Le intestazioni OCR delle colonne E/U sono validate prima dell'assegnazione
delle timbrature. Una singola bounding box sovradimensionata e sovrapposta
può essere ricostruita solo con una sequenza numerata completa e almeno tre
ancoraggi coerenti; le coordinate OCR originali restano immutate. Una geometria
non ricostruibile resta esplicitamente ambigua. Il validatore conserva inoltre
gli orari stampati nella fascia delle timbrature anche quando il parser non
riesce ad assegnarli a uno slot, senza ampliare la fascia verso i totali.
Per applicare la modifica a dati già estratti, rieseguire Parse Documents
(anche sulle pagine precedentemente READY) e poi Merge Integrations; non serve
rieseguire Extract Documents. Il test sintetico è in
`tests/test_punch_column_geometry.py`.

La [patch selettiva Lecco](lecco_delimited_punches.md) documenta il recupero
di marcatori e continuazioni nel layout Ent/Usc con colonne Mens e Calc.

La [patch 1.1.8 per continuazioni E/U](continuation_hour_as_day.md) impedisce
che un orario venga interpretato come giorno e protegge le variazioni di data.

La [patch 1.1.9 per giorno/mese e timbrature E/U](short_date_cartellino.md)
riconosce i cartellini con weekday tra parentesi e protegge i nuovi ID.

La [patch 1.1.11 per weekday e giorno/mese in colonne E/U](weekday_short_date_columns.md) protegge le pagine con un riepilogo contabile ma righe giornaliere effettive.

| Parser | Casi documentali |
| --- | --- |
| Cartellino classico | Rilevazione compatta, riepilogo, uscita isolata, riposo, nome strutturato |
| Cartellino OCR | Testo degradato, separatori, uscita con `rec`, frammenti nelle colonne, totale esterno |
| Cartellino Unico | Prefissi E/U, allineamento testuale, dodici colonne, notte, ultima coppia, uscita isolata |
| Situazione mensile | Titolo OCR, correzione orari, conflitto col calendario, periodo assente, nome strutturato e falso candidato |
| Timbrature Web | Timbri E/U, 24:00, ferie, orari invalidi, identità ambigua |
| WORKFLOW mensile | Sei colonne, slot mancanti, notte, layout assente, periodo assente |

Per aggiungere un caso, copia un `*.case.json` nella cartella del parser. In
`lines` ogni riga è una stringa oppure una lista di parole `[testo, x0, larghezza]`
in punti su una pagina da 595 punti. Le chiavi in `notes` sono i numeri di riga a
partire da 1. Usa `period_lines` per evidenziare il titolo o le righe che mostrano il periodo. I valori in `expected` sono le aspettative del test, verificate
contro gli eventi emessi, i giorni riconosciuti, l'identità e dove previsto gli
slot e la decisione della pagina. I test coprono l'ingresso dei parser dopo
l'estrazione documentale. Le prove su PDF e Tesseract vivono nella suite
[`test_document_ocr.py`](../../tests/test_document_ocr.py).

```powershell
.\.venv\Scripts\python.exe -m pytest tests/test_parser_documents.py
.\.venv\Scripts\python.exe src/scripts/tools/build_parser_catalog.py
.\.venv\Scripts\python.exe src/scripts/tools/build_parser_catalog.py --check
```

## Rilevanza documentale (contratto di refactoring)

Comportamento target, non ancora attestato come implementato: [C3.1](../refactoring/CONTRACTS.md#c31--rilevanza-prima-dei-gap-semantici). Una singola timbratura riconosciuta determina ATTENDANCE anche senza periodo o riga giornaliera. In alternativa, righe giornaliere o movimenti datati determinano ATTENDANCE anche senza timbrature (criteri in OR); l'assenza accertata di tali evidenze con estrazione affidabile consente NON_ATTENDANCE. Segnali incerti impediscono l'esclusione automatica. Il periodo mancante non genera gap sulle pagine NON_ATTENDANCE. Benchmark di regressione su La Spezia prima dell'attivazione.
