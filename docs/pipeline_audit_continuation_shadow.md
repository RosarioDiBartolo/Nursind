# Pipeline Audit — continuation shadow (diagnostica, non operativa)

L'entry point isolato `src/scripts/audit_continuation_shadow.py` riusa
`core.explorer.diagnostics.continuation` come comparatore storico e il veto
sulle direzioni inferite di `core.integration.ai_adjacent_dates`. Non modifica
questi produttori, il parser, Effective o il Workspace.

## Perimetro e politica

Il selettore considera **solo le fonti attive di tipo ai** in entrambi i
blocchi; non interpreta `kind=history` come osservazioni. Legge esclusivamente
le osservazioni già salvate e i dettagli/righe nell'indice Workspace. Tutte le
pagine selezionate sono già revisionate dall'AI; pertanto le firme sono
diagnostiche, non una coda operativa. Anche una corrispondenza con prova
indipendente già sigillata rimane fuori dal recupero, parsing correttivo,
revisione e chiusura gap. Non riapre né invia pagine, non legge/rasterizza PDF,
non avvia OCR o API e non cambia alcuna fonte/entità. Ogni candidato ha
`reviewed_page=true`, `operational_eligible=false`, e flag analoghi disabilitati
per recovery, corrective_parse, review, gap_closure. `date_resolution` e
`production_action` sono null; nessuna coda operativa è esportata.

## Firma e limiti

- U senza data/giorno in testa al movement_list, posizione originale nota e
  osservazione attiva con decisione unresolved missing_day.
- E datata al fondo della pagina immediatamente precedente, direzione osservata
  (non inferred), decisione rappresentata e preciso testimone READY ancora
  presente con stessa data, orario, direzione e identità del documento.
- Digest sorgente concorde tra documenti, record pagina, diagnostica e fonti;
  stesso documento/dipendente/file; stesso riferimento fisico e geometria
  diagnostica corrente. Prima e ultima riga clock fisicamente compatibili.
- Una data già presente sulla prima riga, un conflitto della data precedente,
  coordinate/layout incoerenti, testimone assente, fonti multiple o identità
  discordanti sono veto. La data eventualmente assente nella riga OCR
  precedente è un'indicazione debole, non una prova.
- Il valore `candidate_prior_date` è il valore datato dell'altra osservazione:
  non stabilisce la data di U. Anche dati cronologicamente compatibili non
  dimostrano che la cella data del documento attraversa le due pagine.
  Disposizione macchina: `HOLD_VISUAL_CONTINUATION_NOT_PROVEN`; la firma non
  ammette, modifica, cancella o chiude alcunché.

Il confronto facoltativo con i ledger indipendenti già esistenti verifica
revisione, SHA delle immagini di prova, identità dell'osservazione, SHA
dei payload sulle due pagine e origine della lettura. Una prova obsoleta
o parziale non conferma automaticamente un candidato. Una prova con asset
mancante/alterato interrompe il comando. Un esito confermato significa solo
che un ledger indipendente preesistente è ancora legato alla stessa evidenza,
non che sia operativo.

## Esecuzione diagnostica futura

Da root repo, usare una revisione Workspace nota e una **nuova** destinazione:

```powershell
.\.venv\Scripts\python.exe src/scripts/audit_continuation_shadow.py --workspace runs/.workspace.sqlite --expected-revision 3505 --out runs/diagnostics/continuation-shadow-new/report.json --proof-root runs/diagnostics/unified-closure-20261227/catanzaro-benevento-meyer --max-sources 16000 --batch-size 100
```

`--proof-root` è opzionale; ometterlo non crea nuove prove. Il comando usa
transazioni SQLite read-only brevi, con verifica della revisione all'inizio
di ogni batch/lettura e chiusura immediata. Un cambio di revisione o un'uscita
già esistente fa fallire senza sovrascrivere. Limite batch 1–100; un limite
fonti inferiore al totale produce report esplicitamente parziale, exit 1.
Exit 0 = censimento completato, non certificazione visuale; exit 2 = errore.
Output dettagliato locale, progress INFO con heartbeat, riepilogo breve
sullo stdout. `--json` espone l'intero report locale, `--verbose` aumenta i
log diagnostici. Gli hash legano ogni candidato alle fonti, pagine,
documento, dettagli e testimone READY. Nessun identificativo di operazione è
generato.

## Evidenza storica

I rapporti immutati sotto
`runs/diagnostics/unified-closure-20261227/continuation-date-probe/`
documentano il precedente censimento a revisione 3505:
12.277 fonti ai canoniche (B1 5.079, B2 7.198), 1.197 history escluse,
237 segnali e 41 firme machine (tutte Benevento), 40 HOLD e un'intersezione
con P37 già verificata. P34–36 non superavano il veto direction_inference e
rimangono prove visuali indipendenti separate, non recuperi automatici.
Non applicare quei conteggi come certificazione del nuovo entry point:
il packaging aggiunge controlli fail-closed di identità e READY e non ha
rieseguito l'intero censimento operativo. Test unitari su dati sintetici e
regressioni esistenti, nessuna nuova lettura visuale o chiamata remota.

```powershell
.\.venv\Scripts\python.exe -m pytest tests/test_audit_continuation_shadow.py tests/test_ai_adjacent_dates.py tests/test_ai_quality.py::test_cross_page_candidate_is_not_a_punch -q
```
