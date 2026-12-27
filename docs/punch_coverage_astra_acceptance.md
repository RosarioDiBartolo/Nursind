# Astra — verifica indipendente della copertura

Questo benchmark non cambia alcuno stato operativo: non modifica il Workspace, non invoca OCR o AI a pagamento e non autorizza la pubblicazione. L'assenza di lacune non costituisce da sola una prova di completezza.

## Contratto e misure

La decisione di copertura distingue `SUPPORTED`, `SUSPECT`, `INDETERMINATE` e `NOT_RUN`. Una pagina è supportata soltanto se l'inventario dichiarato esaustivo contiene regioni distinte, ciascuna con prova identificata e stato `REPRESENTED`, `VERIFIED_EMPTY` o `VERIFIED_NON_PUNCH`; una regione sospetta è `SUSPECT`. Una regione senza parole, non ispezionata o una pagina senza inventario non equivale a regione vuota verificata. Il contratto verifica la forma delle prove, non certifica da solo che siano vere o esaustive. Le limitazioni fisiche vanno separate dalla completezza: non indovinare ore, giorni e direzioni tagliati o illeggibili.

L'evaluatore usa il multiset `(date,time,direction)` senza deduplicare occorrenze fisiche distinte. I marcatori di mezzanotte devono essere attestati dal gold. Misura recall sulle pagine difettose **prima** del recupero, falsi positivi sui controlli, omissioni, extra, falsi READY, READY non adjudicati, precisione delle aggiunte e perdita di eventi corretti dopo recupero. IoU >= 0.5 con abbinamento uno-a-uno misura localizzazione di omissioni fisiche indipendenti; un'intera riga o pagina non equivale alla localizzazione del token.

## Risultato storico (sviluppo, non holdout)

240 pagine M5: 13 difettose, 10 segnalate; 8 con omissioni, 6 segnalate; 4 falsi READY su 180, 1 READY non adjudicabile; 88 omissioni, 18 extra. Su 11 omissioni visive localizzate già note, solo una localizzazione stretta e 10 candidati a copertura più ampia. Questo non autorizza la certificazione READY. L'evidenza storica va considerata esposta agli sviluppatori.

## Congelare un campione nuovo

`PYTHONPATH=src` (in PowerShell `$env:PYTHONPATH='src'`). Modulo `core.punch_coverage.benchmarks.coverage_acceptance`:

```powershell
.venv\Scripts\python.exe -m core.punch_coverage.benchmarks.coverage_acceptance historical --root runs/diagnostics/adaptive-coverage-20261226 --out runs/diagnostics/astra-new-historical.json
.venv\Scripts\python.exe -m core.punch_coverage.benchmarks.coverage_acceptance freeze --workspace runs/.workspace.sqlite --revision <REVISIONE> --exclude <REGISTRO_IDENTITA_ESPOSTE> --exclude <ALTRO_REGISTRO> --out <NUOVA_DIRECTORY>
```

Il freeze legge una transazione SQLite in sola lettura e verifica la revisione. Produce `manifest.json`, `baseline-sealed.json`, `blind.json`. Gli ultimi 100 campioni sono challenge bilanciati per stato/lotto, inclusi READY; i primi 299 sono da cluster sorgente READY scelti via hash con seed fisso e pagina READY a scelta casuale all'interno del PDF. Sha PDF, documento e alias sorgente sono disgiunti tra campioni; le esclusioni registrate sono attestate con hash dei file, senza importare categorie o risposte. Restano possibili esposizioni storiche non registrate e correlazioni tra famiglie/layout: stimando `random source cluster -> random READY page` non affermiamo di stimare la prevalenza uniforme su tutte le pagine. Non usare il campione come training; separare annotatori e implementatori.

### Lettura indipendente

```powershell
.venv\Scripts\python.exe -m core.punch_coverage.benchmarks.coverage_acceptance render --blind <DIR>/blind.json --sources runs/sources --out <DIR>/visual-299-309 --start 299 --stop 309
```

Il renderer verifica SHA del PDF, seleziona la pagina 1-based, usa solo il PDF/raster nella rotazione originale e scrive ricevute SHA del raster. L'annotatore riceve solo immagini (senza stato corrente, predizioni, overlay, OCR, output parser, ID lotto o categoria). Rendere disponibili ingrandimenti ricavati dalla stessa immagine se necessario. Confusione visiva -> seconda lettura cieca o `uncertain`; nessuna ricostruzione dalla sequenza dei giorni. Annotare tutte le occorrenze visibili e le loro bounding box normalizzate in [0,1] nel frame della fonte rendered; normalizzare le rotazioni in un frame comune prima del confronto. Un annotatore non deve selezionare omissioni guardando candidati del rilevatore: annota tutte le occorrenze; dopo il seal del gold un adjudicatore associa quelle assenti alla baseline congelata e conserva le box fisiche, senza modificare il gold originario. Registrare separatamente non timbrature, marcatori e regioni illeggibili. Le immagini con dati personali rimangono in locale.

## Formato pacchetti e valutazione

Manifest, baseline, prediction e gold devono avere `id` calcolato tramite `fingerprint` di tutti i campi tranne id. Gli ultimi tre includono `schema`, `manifest_id`, `revision`, `records`. Ogni record candidate e gold include `sample_id`, `source_digest`, `page_no`, `layout_revision` esattamente come nel manifest. Il record candidate, congelato prima delle etichette, contiene `events`, `detection_signal` pre-recupero, `candidate_boxes`, `signal`, `inventory_exhaustive`, `regions` (ogni regione `region_id`, `evidence_id`, `status`). Il gold contiene `label_status` tra `complete_readable`, `nonattendance_confirmed`, `partial_unreadable`, `physical_limitation`, `uncertain`; `events`, `printed_midnight_markers`, `unreadable_regions`, `omission_boxes` post-adjudication. Eventi: `date` ISO, `time` HH:MM/24:00 e `direction` E/U. Box `[x0,y0,x1,y1]` con coordinate normalizzate, stessa orientazione verificata. Una box non verificabile va omessa dalla metrica fisica, non inventata. Mancata annotazione resta unknown.

```powershell
.venv\Scripts\python.exe -m core.punch_coverage.benchmarks.coverage_acceptance evaluate --manifest <DIR>/manifest.json --baseline <DIR>/baseline-sealed.json --predictions <DIR>/candidate-sealed.json --gold <DIR>/visual-gold-sealed.json --out <DIR>/report.json
```

### Criterio di avanzamento

Serve almeno 50 pagine realmente difettose, 50 controlli leggibili esatti e 50 omissioni fisiche indipendenti; sensibilita >=95%, localizzazione >=80%, nessuna perdita di eventi corretti. Se il challenge non produce 50 difetti, ampliare con seed/quote preregistrati senza selezionare dal rilevatore stesso e senza ricontare gli esempi di sviluppo. Le metriche di recupero devono riferirsi al gold sigillato. Nessun READY ignoto o difettoso nella verifica dei 299 cluster READY; il candidato non puo' passare dichiarandoli tutti indeterminati. Se un nuovo candidato cambia il suo insieme di READY, campionare anche tale insieme in modo indipendente. Anche zero errori su 299 fornirebbe un limite superiore illustrativo (~1% a 95% con assunzione iid), non una garanzia: aggregazione per famiglia, copertura e correlazione impongono cautela. Nessuna di queste misure giustifica da sola un aggiornamento operativo.
