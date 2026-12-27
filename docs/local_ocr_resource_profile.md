# Risorse locali: esecuzione OCR regionale, senza reprocessing

## Cosa rallenta oggi

PC i7-3770, 4 core fisici/8 thread, 32 GB RAM, dischi SATA SSD. Il carico
corrente non è una misura del costo dell'OCR: visual/replay/audit fanno
anche molte letture/scritture random. Alle 16:54:57–59 tre campioni host
misuravano CPU 39,1/45,0/41,3%, RAM disponibile 18,1 GiB, spazio progetto
199,9–199,6 GiB; produttori ancora attivi. L'advisory restituisce PAUSE per
**un nuovo batch OCR regionale**, non ferma i diagnostici esistenti.
Non usare E: come scratch (pochi GiB liberi). Non è stata lanciata OCR.

Bottleneck verificati nel codice:

- `analysis_request_recovery.run_bounded`: seleziona e legge le ROI in
  sequenza. `CellReader` riusa un motore RapidOCR locale, CPU, intra/inter 1.
  Per ogni ROI esegue raw300 + contrast450, entrambe recognition-only; un
  CHECK_LOCAL_INK può rendere prima anche lo screening a 216 dpi.
- In `attempt`, `PDFSources.resolve` calcola SHA dell'intero PDF all'inizio
  e alla fine **per ROI**, e si apre/chiude il PDF per ogni regione. Su N
  ROI dello stesso PDF questo può fare 2N letture/hash completi; col gruppo
  sorgente verificato, 2 in totale (es. 8→2 per 4 ROI). E un risparmio di
  I/O potenziale, non una misura di speedup totale. I raster delle varianti
  hanno dpi distinti: non riusare un raster ridimensionato, non cambiare
  pixel, clipping o trasformazioni per risparmiare tempo.
- Le ricevute pregresse vengono enumerate e confrontate per ogni batch.
  L'adapter oggi acquisisce il lease per blocco dopo aver caricato il
  pregresso. **Due CLI correnti non possono essere lanciati in parallelo**
  nemmeno con offset distinti: attendono/leggono snapshot del pregresso
  non necessariamente aggiornati e gli alias fisici possono attraversare
  i blocchi.
- Il produttore obblighi ordina tutti gli eleggibili a ogni batch, poi
  rilegge gli esatti job/trace. Si può riusare il piano corrente sotto
  controllo del seal; non cambiare ordine di priorità o ammissibilità.
- La benchmark OpenCV non giustifica sostituire l'OCR o raggruppare crop
  in un tensore più grande: riconoscimento batch reale 984,75s contro
  784,09s individuale (+25,6%), drastiche perdite del rilevatore OpenCV.
  Non ripetere l'OCR di pagina o riaprire letture riuscite. Iniziare con
  parallelismo **tra ROI indipendenti di sorgenti diverse**.

## Helper implementato (advisory, non esecutore)

`src/core/tools/local_ocr_resources.py`: profilo adattivo, validazione
di proposte di reservation fisiche e grouping per digest PDF, lettura
immutabile limitata a 128 MiB per sorgente, SHA pre-commit per gruppo.
`src/scripts/local_ocr_resource_profile.py` campiona con psutil (già
dipendenza del progetto) CPU, RAM e spazio effettivo del volume del
progetto. Eseguito sul PC senza OCR:

```powershell
.venv\Scripts\python.exe src/scripts/local_ocr_resource_profile.py --project runs --upstream-active --json
```

Per default stamperà il profilo senza dettagli; `--json` esplicito,
`--verbose` logging. La disk queue deve essere una misura di **disco fisico
che ospita il progetto**, non una media tra C/E o un dato inventato.
Windows può esporla con:

```powershell
Get-CimInstance Win32_PerfFormattedData_PerfDisk_PhysicalDisk | Select-Object Name,CurrentDiskQueueLength
```

Identificare la riga del disco che contiene C: e ottenere tre campioni
recenti. Passarli cronologici via `--disk-queue Q1 Q2 Q3` (sostituire con
valori misurati; se non disponibili omettere il parametro, il helper
sceglie conservativamente un worker). Le misure CPU/RAM/spazio vengono
raccolte al momento del comando. Quando inserito nel coordinator, misurare
la coda fisica e gli altri valori negli stessi intervalli; non trattare
valori manuali vecchi come telemetria continua.

| Profilo iniziale | Worker x intra-op | Guardie di partenza |
|---|---:|---|
| PAUSE nuova OCR | 0 | upstream attivo; oppure CPU >=85%, RAM <6 GiB, C libero <12 GiB, o queue >=8 |
| Conservativo | 1 x 1 | misure mancanti o risorse contese; queue >2, CPU >65%, RAM <12 GiB, C libero <20 GiB, o non ancora stabilizzato |
| Bilanciato | 2 x 2 | 3 campioni recenti sani: queue <=2, CPU <=65%, RAM >=12 GiB, C libero >=20 GiB |
| Throughput | 4 x 1 | da >=2 worker, 3 campioni eccellenti: queue <=1, CPU <=35%, RAM >=16 GiB, C libero >=20 GiB |

In tutti i profili inter-op=1, CPU-only PP-OCRv5, niente whole-page OCR;
sul i7-3770 il budget intra-op richiesto non supera quattro core fisici.
Impostare OMP/MKL/OpenBLAS e OpenCV a un thread nel futuro worker *prima*
dell'import delle librerie; ogni worker mantiene uno solo dei
`CellReader` per tutta la sua vita. ONNX/Det/Rec possono avere pool
separati e thread runtime ulteriori: il prodotto worker x intra-op è un
budget richiesto, non il numero esatto di thread reali, e va misurato
sull'intero albero di processi. Priorizzare BelowNormal e batch piccoli.
Le soglie sono **empiriche iniziali**, non misure di prestazioni validate;
ridurre o fermare solo i nuovi dispatch, lasciare finire/registrare le
letture in corso. Ri-osservare almeno tre campioni 1s prima di aumentare;
nessun nuovo profiler pesante in background.

## Integrazione successiva, dopo completamento dei seal correnti

Non sono modificati il produttore obblighi, il reader, il replay, il
visual o l'audit sigillati; **il helper non è ancora collegato** al batch
OCR. Quando il census è completo, si può creare/versionare un consumer
di esecuzione sopra i contratti esistenti, senza mutare i producer seal.
Sequenza:

1. Una sola lease globale (entrambi i blocchi) **prima** di leggere la
   storia, source alias, stato review, revisione e piano. Verificare
   l'esatto output producer seal e tutte le sorgenti. Se necessario
   acquisire lease di blocco solo *dopo* quella globale; nessun processo
   concorrente del vecchio CLI. Riusare l'inventario review esistente:
   ogni pagina fisica con qualunque alias già AI/manualmente rivista è
   esclusa, e una storia ignota/incompleta è HOLD. Solo queue già
   execution_admissible, massimo 30 ROI totali, massimo 4 per pagina
   impartito dal produttore, budget globale <=900s.
2. Sotto quella lease il coordinator ricarica ricevute e in-flight
   storiche, con esatta identità fisica e frame. `plan_reservations`
   propone un'assegnazione solo se inventario completo e producer
   verificato, trattando qualsiasi sovrapposizione già letta/riservata,
   layout diverso della stessa pagina, duplicato o stato review ignoto
   come HOLD. Il helper non sostituisce le verifiche di prior/trace
   esistenti; il caller deve normalizzare le ricevute storiche e
   rivalidare il predecessore. Prima di dispatch registrare durable
   le reservation nel namespace del consumer, usando le ricevute
   esistenti e senza un nuovo archivio di produzione. Un crash con
   esecuzione incerta resta HOLD, non un retry automatico.
3. Raggruppare per digest PDF (tutte le ROI della stessa sorgente a **un
   worker**), conservare rank entro sorgente, distribuire gruppi disgiunti
   tra 1/2/4 worker. `read_verified_source` fornisce i byte verificati;
   aprire `pymupdf.open(stream=raw,filetype="pdf")` una volta per gruppo,
   tenere una pagina PDF per volta, rendere esattamente i clip e varianti
   correnti. Nessuna nuova immagine su disco, mai unire crop/pad
   adiacenti, preservare completamente guardia di bordo/neighbor/ink e
   coordinate. File oltre il limite RAM restano nel percorso seriale
   esistente o HOLD; non indebolire le verifiche. Profilare source hash,
   open, render, inference, commit separatamente.
4. Un solo writer coordinator: attendere risultati worker, riverificare
   una volta lo SHA sorgente per gruppo, la revisione e il predecessore
   di ogni richiesta. Registrare atomicamente le ricevute immutabili
   secondo stesso contratto con lineage del consumer. In caso di
   cambiamento di fonte, non emettere un risultato utilizzabile e
   conservare l'HOLD. Niente canonical gap closure o integrazione,
   sempre prova indipendente separata. Il helper non persiste né
   esegue queste transazioni oggi.

Primo test operativo dopo i producer: 30 ROI deterministiche e disgiunte,
dry run esatto e limite 900s. Scegliere 1/2/4 in base alla telemetria,
eseguire **una volta** solo tranche con nuovi candidati non rivisti,
variare profilo fra tranche indipendenti e confrontare tempi normalizzati
per area/tipo ROI, chiamate, I/O, RSS, copertura e HOLD. Così si evita di
rifare letture per un benchmark. Nessuna promessa di speedup prima dei
risultati reali. Mai scambiare un tempo minore per prova di correttezza.
