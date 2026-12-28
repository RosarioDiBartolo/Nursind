# Aggregato diagnostico del discovery

`src/scripts/summarize_attendance_discovery.py` legge un journal concluso e le
proiezioni Explorer della stessa revisione in transazioni SQLite read-only.
Richiede revisione e policy esplicite; rifiuta journal incompleti, identità
discordanti e directory di output coincidenti con quelle degli input.
Non legge detail_projection, non ripete parser/OCR e non aggiorna LIVE.

```powershell
.venv\Scripts\python.exe src/scripts/summarize_attendance_discovery.py --workspace runs/.workspace.sqlite --journal runs/diagnostics/attendance-discovery/3541/9e9e50c640ade54f74d356effba18be2d8f920eb2907c21f4d66a8c21a7098ce/journal.sqlite --output runs/diagnostics/attendance-discovery/3541/9e9e50c640ade54f74d356effba18be2d8f920eb2907c21f4d66a8c21a7098ce/aggregate-v1 --revision 3541 --policy 9e9e50c640ade54f74d356effba18be2d8f920eb2907c21f4d66a8c21a7098ce
```

Output normale e `--verbose`: una riga di esito con conteggi e percorsi.
`--json`: summary completo su stdout, mai l'elenco delle pagine. Progressi
INFO e heartbeat durante attese su stderr. Exit 0: aggregazione completa;
2: campi canonici/proiezioni/storico mancanti o incoerenti; 1: errore.
COMPLETE descrive l'aggregazione, non completezza delle timbrature.

`summary.json` distingue blocchi, origine, stato/motivo canonico, storico
memorizzato e quello ricavato dai registri di revisione. `pages.jsonl` usa ID
hash del riferimento, SHA della fonte e pagina: nessun nome, testo o path PDF.
Il flag operativo è letto solo dopo `stored_page_state`; la sua assenza non
diventa un permesso. Uno storico protetto in conflitto con un flag true è
segnalato. Nessuna selezione operativa viene prodotta automaticamente.

Le occorrenze mensili restano riferite al gruppo: un giorno atteso può
localizzare più pagine e non prova una riga mancante. La disponibilità di
`delivery_counts` e `gap_counts` è conteggiata separatamente; un campo assente
non viene sostituito con zero. Le protezioni storiche non vengono riscritte.
Le tipologie disponibili vengono inoltre lette da `residual_gaps` (motivi,
anche multipli separati da punto e virgola) e `gap_evidence` (tipo e stato).
Le occorrenze e il numero di pagine per categoria sono distinti; gli stati
dell'evidenza restano separati, senza sommare risolto e aperto come lavoro residuo.

Risultato verificato rev3541: 11.801 pagine, 232 gruppi, 9.628 protette,
11.801 flag operativi false, 105 origini HOLD. `gap_counts` assente su tutte;
`delivery_counts` disponibile su tutte. Il report locale conserva i dettagli.
Eventuali campioni visivi devono essere diagnostici, con esclusioni documentate
per fonte intera e stato HOLD_AMMISSIONE; non sono ammissioni operative.
