# Diagnostica shadow: classificazione incoerente con presenze

## Causa verificata, non modifica operativa

Quattro pagine La Spezia (Codex P22–P25) hanno una testata che indica mese/anno
e timbrature visibili. Il ledger fisico F1 le classifica come attendance.
Tutte le quattro risultano `rows_considered=0`, `page_kind=summary`; il
classificatore `core.events.extraction.page_analysis.classify_page_kind` tratta
come summary una pagina a zero righe selezionate con "Totali" o "Saldo",
anche se la dicitura si trova nel riepilogo a fondo pagina. Il rilevatore
indipendente già presente, `analyze_page`, le riconosce invece come
attendance (una riga e 1–2 clock espliciti riconosciuti per pagina). Il
deficit delle righe è a monte, inclusi OCR confusi nelle celle giorno e
marcatori E/U distorti. La classificazione incoerente è una conseguenza
dimostrata della dipendenza dal conteggio delle righe, non prova che cambiando
il solo flag si recuperino eventi.

**Stato attuale:** sono già `error_unrecognized_page`, `UNRECOGNIZED`,
`REVIEW_REQUIRED`, non false READY né NON_ATTENDANCE. Non rimuovere dalla
revisione, non chiudere gap né pubblicare eventi sulla base della firma.

## Consumer shadow e confini

`src/scripts/audit_classification_shadow.py` riusa
`analyze_page`, il riconoscitore di clock espliciti E/U con ancore
(`explicit_signals`), la primitiva periodo e il classificatore corrente.
Restituisce separatamente:

- `POTENTIAL_WRONG_CLASSIFICATION`: contraddizione verificata nel layout
  con attendance indipendente, una riga/un punch riconosciuti, assenza di
  famiglia amministrativa positiva, e una firma ristretta della famiglia
  mensile (non employer-specific): titolo mese/anno coerente con quello
  Parsed, limite della colonna giustificativi, almeno cinque celle numeriche
  distinte in progressione, almeno tre righe con cella numerica e clock
  esplicito, almeno sei ancore E/U prima dei giustificativi, entrambi i versi.
- `ATTENDANCE_CONTRADICTION_ONLY`: evidenza esistente positiva ma firma
  geometrica mensile non provata.
- `NO_POSITIVE_SIGNATURE`, `HOLD_LAYOUT`, `NOT_TARGET`: non certificano la
  classificazione o la completezza.

La progressione è solo supporto strutturale; non assegna il giorno al clock,
non corregge cifre e non inferisce righe mancanti. Le coordinate del layout
congelato non costituiscono nuove attestazioni PDF. Nessuna ammissione:
`admission=NONE`, nessuna proposta di CREATE/UPDATE/DELETE, né correzione
automatica della classificazione. Il report include fonti storiche
AI/manuali presenti e impone `review_campaign_eligible=false` per tutta la
coorte: usare soltanto prove/riletture esistenti e lavoro software locale;
nessun nuovo invio di pagine già riviste.

Controlli: quattro prove F1 source/layout/detail-bound e tutti i 53 negativi
indipendenti storici Astra con etichetta nonattendance_confirmed delle due
edizioni sigillate. Sono **DEVELOPMENT_EXPOSED**; non e un nuovo holdout.
Controllo esatto Workspace 3505 prima e durante le letture brevi, digest
del blob dettaglio contro ledger per le prove. Nessuna lettura di journal
produttori attivi, nessun OCR, nessun upload, nessun database aggiuntivo.
Nessuna pretesa di stima precision/recall globale da questa coorte.

## Comando

```powershell
$base='runs/diagnostics/astra-coverage-acceptance-20261227'; .venv\Scripts\python.exe src/scripts/audit_classification_shadow.py --revision 3505 --ledger runs/diagnostics/unified-closure-20261227/la-spezia-pisa/ledger.json --dataset "$base/freeze-v2/manifest.json" "$base/freeze-v2/baseline-sealed.json" "$base/freeze-v2/visual-gold-adjudicated-consensus-v2.json" --dataset "$base/freeze-supplement-v1/manifest.json" "$base/freeze-supplement-v1/baseline-sealed.json" "$base/freeze-supplement-v1/visual-gold-adjudicated.json" --out runs/diagnostics/unified-closure-20261227/classification-shadow/report-v2.json
```

L'output e immutabile e non modifica il package Pipeline Audit, i cui
moduli sono sigillati dal journal corrente. Per un report diverso scegliere
un nuovo percorso. Opzioni `--verbose`, `--json`. Logging progressivo per
pagina; il default omette i dettagli documentali.

## Piano di correzione prospettico

1. Censire la firma shadow sul dataset completo solo quando i produttori
   correnti sono conclusi; tenere separate pagine con prove esistenti e
   candidati globali sconosciuti. Non applicare correzioni per solo match.
2. Per i casi verificati, separare `page_kind` descrittivo e rilevanza
   documentale: il fallback "summary" non deve sovrastare evidenza positiva
   attendance. La correzione del tipo non certifica le timbrature.
3. Per recuperare i punch, indagare separatamente il recognizer delle righe
   giornaliere e i token E/U della famiglia; eseguire il replay isolato sul
   layout congelato e usare i ledger F1 per i controlli di occorrenza. Se
   mancano cifre leggibili, mantenere HOLD o recupero regionale minimo
   successivo solo sotto regole di prova/autorizzazione.
4. Controlli positivi e negativi, inclusi contabilità con orari/durate,
   cedolini, copertine, riepiloghi e assenze. Validazione source-disjoint
   successiva; preservare identita AI/manuali e non confondere correzione di
   un tipo con miglioramento dei conteggi. Nessuna auto-pubblicazione da
   queste ricevute di sviluppo.

## Risultato storico verificato

57/57 casi completati: 4/4 prove con firma forte, 35/35 controlli negativi
pertinenti senza firma, 18 controlli fuori bersaglio. Zero segnalazioni nei
53 negativi storici; non stimare precisione generale da questo campione
arricchito. Tempo del consumer 6,4 s, oltre import Python.
Il report iniziale `report.json` rimane immutabile: 4 contraddizioni di
attendance, ma il confronto geometrico del periodo non era applicabile
perché i campi Workspace erano stringhe CSV e la primitiva restituisce
interi. Il report `report-v2.json` usa il confronto numerico esatto
(solo stringhe di cifre), non modifica alcuna soglia, e segnala eventuali
mismatch in modo esplicito.
