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
pipeline sui campioni. La logica condivisa per il nominativo Ã¨ quella usata dal
mapping e viene eseguita separatamente dall'estrazione degli eventi.

## Estrazione per pagina

Il router di `extract_events` lavora sui JSON locali di `extract_documents`.
Su ciascuna pagina estrae il nominativo e risolve il periodo separatamente dalle
timbrature. Una data esplicita sulla riga permette anche movimenti di mesi
diversi nella stessa pagina.

I titoli conosciuti ordinano i tentativi. Per un layout simile già verificato,
il primo tentativo usa la strategia preferita del cluster. Il validatore confronta
i risultati con marcatori e celle individuati nella pagina, includendo posizione
e verso quando la colonna è etichettata. Un risultato interamente riscontrato e
coerente con il calendario può chiudere la ricerca. Altrimenti vengono provate
le strategie rimanenti e viene conservata una sola interpretazione. Assegnazioni
incompatibili della stessa cella producono `conflicting_results`.

In `pages.csv`, `strategy_attempts` elenca le strategie effettivamente invocate,
`strategy_validated` indica se il confronto indipendente ha confermato il
risultato. `explicit_unmatched` e `clock_cells_unmatched` contano rispettivamente
marcatori e celle rimasti scoperti. Un orario illeggibile già nell’artefatto OCR
può sfuggire anche al validatore. I checkpoint e le preferenze validate sono
conservati nello SQLite dello step eventi.

| Parser | Casi documentali |
| --- | --- |
| Cartellino classico | Rilevazione compatta, riepilogo, uscita isolata, riposo, nome strutturato |
| Cartellino OCR | Testo degradato, separatori, uscita con `rec`, frammenti nelle colonne, totale esterno |
| Cartellino Unico | Prefissi E/U, allineamento testuale, dodici colonne, notte, ultima coppia, uscita isolata |
| Situazione mensile | Titolo OCR, correzione orari, conflitto col calendario, periodo assente, nome strutturato e falso candidato |
| Timbrature Web | Timbri E/U, 24:00, ferie, orari invalidi, identitÃ  ambigua |
| WORKFLOW mensile | Sei colonne, slot mancanti, notte, layout assente, periodo assente |

Per aggiungere un caso, copia un `*.case.json` nella cartella del parser. In
`lines` ogni riga Ã¨ una stringa oppure una lista di parole `[testo, x0, larghezza]`
in punti su una pagina da 595 punti. Le chiavi in `notes` sono i numeri di riga a
partire da 1. Usa `period_lines` per evidenziare il titolo o le righe che mostrano il periodo. I valori in `expected` sono le aspettative del test, verificate
contro gli eventi emessi, i giorni riconosciuti, l'identitÃ  e dove previsto gli
slot e la decisione della pagina. I test coprono l'ingresso dei parser dopo
l'estrazione documentale. Le prove su PDF e Tesseract vivono nella suite
[`test_document_ocr.py`](../../tests/test_document_ocr.py).

```powershell
.\.venv\Scripts\python.exe -m pytest tests/test_parser_documents.py
.\.venv\Scripts\python.exe src/scripts/tools/build_parser_catalog.py
.\.venv\Scripts\python.exe src/scripts/tools/build_parser_catalog.py --check
```

