# Censimento generico della somiglianza tra pagine

Tool diagnostico indipendente: non classifica cartellini, non usa eventi,
parser ID, stato di revisione o tassonomia per costruire i vettori. Le pagine
sono le unità di clustering; un documento può appartenere a più gruppi.

```powershell
.venv/Scripts/python src/scripts/document_similarity.py --run "runs/Blocco 1" --out benchmarks/document-similarity-blocco1 --revision 235
```

* Snapshot della sola Workspace centrale in modalità read-only; revisione
  iniziale e finale in report. Una revisione cambiata rende il report storico
  (exit 2), non lo rietichetta come corrente.
* Layout: densità geometrica di word box (griglia normalizzata e proiezioni),
  nessun testo; almeno 8 box validi. Verifica source SHA e fingerprint del
  layout rispetto allo snapshot. Assenza di evidenza resta unknown.
* Visual: griglia di inchiostro e bande orizzontali/verticali del PDF originale
  (45 DPI), in presenza di PDF locale con hash verificato. Nessun download.
* Hybrid: layout + visual + distribuzione grossolana delle forme di token
  (alfabetico, numerico, alfanumerico, altro, lunghezza <=4/>4); non conserva
  parole, identificativi, nomi né hash di testo. È un confronto strutturale,
  non semantico. Le forme sono volutamente povere per limitare PII.
* Il confronto visual/layout/hybrid è sul medesimo campione hash-deterministico
  per lotto (24 per default; `--visual-per-lot` aumenta la copertura).
  Il census layout attraversa tutte le pagine. Il campione non è un gold
  standard e privilegia l'equilibrio tra lotti, non la loro proporzione.
* Grafo di densità approssimato OpenCV FLANN: massimo 24 vicini, raggio
  configurabile `--radius` (0.36), almeno `--min-group` (5). Nessun numero
  prefissato di cluster, nessuna matrice N². Non è HDBSCAN: il raggio è
  comune, i vicini sono approssimati, catene di densità possono unire
  famiglie. Similarità al centroide e rumore sono diagnostiche, non
  classificazioni certe. Non confrontare label numeriche tra run.
* Cache SQLite separata `features.sqlite`: vettori anonimi, chiave da
  versione feature, identità pagina, layout/source SHA e size/mtime file.
  Commit per documento, riavvio idempotente; un PDF prima non disponibile
  può venire riprovato per il campione. File e output non entrano in Git.
* `report.json`: membri, rappresentanti, coesione, composizione per lotto,
  stati, somme di open gaps e ai_missing, gruppi per documento (mixed).
  Le metriche Workspace sono aggiunte solo DOPO il clustering. Non sono
  valori di completezza verificata e open gaps non equivalgono a timbrature
  mancanti. `page-search.json`: import in Explorer tramite Ricerche,
  gruppi suspected con identità canoniche, score numerico. Noise/unknown
  in report, non presentati come famiglie confermate.
* I gruppi sono ipotesi da verificare visivamente e usare come selezioni
  diagnostiche, non regole del parser. Nessuna review/OCR/Parse o scrittura
  centrale, nessuna modifica alle pagine.

`--json` stampa il report integrale; default e verbose stampano solo
il riepilogo, con heartbeat su stderr. Ripetendo il comando si riusano
feature compatibili, ma si ricalcolano clustering e stato Workspace.
