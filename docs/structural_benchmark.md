# Benchmark strutturale OCR — B1 input e riferimento

## Obiettivo

Confrontare la geometria visiva prima del riconoscimento del testo, senza
modificare OCR, parser o Workspace. Un candidato di layout non è ground truth.
Tutti i file con dati reali sono locali e ignorati da Git in `benchmarks/`.

## Contratto e comandi

- `nursind.structural.dataset.v1`: manifest sigillato (hash canonico), 5
  strati candidati in quote uguali. Identità della pagina = SHA256 PDF + numero
  fisico (1-based); duplicati rifiutati. Raster RGB PNG, DPI fisso, hash, width,
  height, rotazione e coordinate `normalized_upright_raster_top_left_v1`.
  Bbox `[x0,y0,x1,y1]` con valori 0..1 nella stessa pagina rasterizzata.
- `nursind.structural.reference.v1`: singola pagina, dataset identity e raster
  SHA256, revisione append-only e `previous_identity` (CAS). Sezioni
  `geometry`, `days`, `punches`, `empty_cells`, ognuna con `coverage`
  (`not_annotated`, `partial`, `complete`), `verification` (`candidate`,
  `verified`), `items`, e provenienza indipendente per `verified`.
  `geometry.items`: `{id,kind,bbox}` con `kind=region|row|column|cell`; cella
  richiede `row_id,column_id`. `days.items`: `{day,row_id?}`; `punches.items`:
  `{day,time,direction,cell_id?}`; `empty_cells.items`: ID di celle senza punch.
  Una sezione non annotata non equivale a zero eventi/celle. Una sezione
  completa esplicitamente verificata può avere zero elementi.
- Il manifest contiene lo strato **proposto** da thumbnail, da confermare in
  annotazione; non è una classificazione gold. Una revisione di etichette
  conserva quelle precedenti e non cambia i raster/input.

```powershell
py src/scripts/benchmark_structure.py prepare benchmarks/structure-b1-selection/candidates.json --name structure-b1-v1
py src/scripts/benchmark_structure.py verify benchmarks/structure-b1-v1
py src/scripts/benchmark_structure.py annotate benchmarks/structure-b1-v1 benchmarks/my-label.json
py src/scripts/benchmark_structure.py --json verify benchmarks/structure-b1-v1
```

Il prepare legge solo i PDF esplicitamente selezionati, verifica SHA originale,
non scarica da Drive, non fa OCR. Un originale mancante è `partial`, exit 2.
Nessun PDF, raster o riferimento personale viene salvato in Git. CLI `verify`
verifica raster e catene di annotazioni; `annotate` rifiuta input stantii,
bbox invalide, celle senza riga/colonna, celle contemporaneamente vuote e
occupate, riferimenti senza raster/provenienza dichiarata.

## Primo dataset locale (23 dicembre 2026)

- `benchmarks/structure-b1-v1/manifest.json`, 40/40 raster verificati 150 DPI,
  8 per ciascuno dei cinque strati **candidati**: bordi completi, parziali,
  borderless/sparsamente delimitati, scansioni difficili, misti/complessi.
- Pool deterministico limitato a 7 documenti per lotto (ordinamento SHA del
  nome, terza pagina o ultima disponibile), più seed Grosseto con riferimento
  visivo preesistente. Selezione manuale da thumbnail: 40 da 71 PDF/page
  candidate, Grosseto/Pisa/Bologna/La Spezia/Meyer/Mantova/Ragusa. Non è
  campionamento rappresentativo statistico e non classifica tutto il blocco.
- Catanzaro/Latina: quattro candidate supplementari in
  `benchmarks/structure-b1-selection/pending-source.json`, originali non
  reperiti nelle cache ispezionate. Nessuna quota consumata; reinserire in una
  nuova versione se i PDF verificati diventano disponibili.
- **5/40** pagine con annotazione geometrica indipendente **parziale** (una
  per strato): 5 regioni principali, 10 righe, 10 colonne e 20 celle, bbox
  manuali approssimate a raster 150 DPI. Quattro pagine giorni parziali, tre
  celle-vuote parziali; 2 pagine con 35 eventi verificati parzialmente (33 da
  riferimento PDF Grosseto già verificato, 2 letti visivamente su raster).
  Nessuna pagina dichiarata gold completa; 35 ancora senza geometria annotata.
- Prove locali: `benchmarks/structure-b1-selection/` conserva candidati,
  thumbnail e overlay coordinati manuali. I riferimenti sono in
  `benchmarks/structure-b1-v1/references/` e legati agli hash esatti.

## B2 interfaccia comune

Ogni adapter deve leggere gli stessi PNG congelati senza OCR/riscalatura
nascosta; convertire eventuali coordinate di lavoro nel sistema normalizzato
sopra. Produrre per caso `{case_id,raster_sha256,status,geometry,elapsed_ms,
phase_ms,warnings}` sotto report con schema `nursind.structural.experiment.v1`,
`dataset_identity`, `adapter_id`, configurazione/versione, e tempi di setup
separati. `geometry` usa il contratto B1, celle con link validi; nessun
presunto orario, direzione o testo se metodo solo geometrico.

S1: OpenCV morfologia linee; S2: proiezioni/componenti connesse; S3:
clustering geometrico. Adapter modelli S4–S6 eventuali, separati e opzionali;
nessun download/servizio a pagamento in B1.

Confronti: matching 1:1 per tipo geometrico con IoU >= 0.5 (riportare anche
IoU medio delle coppie, copertura e conteggi); righe/colonne/celle/regioni
separate. Solo sezioni `verified` entrano nel confronto. Per `partial`
riportare matched/annotated e IoU dei riferimenti, **non** precisione/F1
completa né false-positive rate fuori dall'area annotata. Per `complete`
calcolare precision, recall, F1 con denominatori espliciti. Aggregare tempi
p50/p95 per strato e totale, errori/skipped, CPU se disponibile; non escludere
silenziosamente input problematici. Stessi hash/config per confronti.

Accettazione B1: 40 raster verificabili, sezioni e revisioni validate, fixture
offline e CLI; ampliamento gold necessario prima di conclusioni generali
sulla qualità geometrica o sui recuperi OCR.
