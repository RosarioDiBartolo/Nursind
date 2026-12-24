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

Per l'integrazione nativa il CLI genera anche `membership.sqlite` mediante
pubblicazione atomica da receipt verificati. Si può rigenerare senza altro
censimento con `--membership-only` sulla stessa cartella. `metadata` conserva
schema, block, workspace_revision e identità dei due report; `groups` conserva
id, label, count e coesione del census; `membership` conserva lot, page_ref,
layout_revision, source_digest, parser_fingerprint, group_id e similarity,
PK(lot,page_ref) e indice(group_id,lot,page_ref). Chi consuma il sidecar verifica
l'identità corrente della pagina; i conteggi del report sono storici e NON
sostituiscono i conteggi Workspace dopo i filtri. Pagine unknown/noise o prive
di identità verificabile non sono nella membership, quindi rimangono non
raggruppate. Non si carica il report delle 47k pagine nel frontend.

## C1, Blocco 1, revisione 235 (24 dicembre 2026)

Census reale completato senza modificare la revisione: 47.740 pagine,
46.132 layout validi, 42.862 pagine in 129 cluster (89,8%),
3.270 noise, 1.608 unknown. 22 gruppi cross-lotto, 795 documenti misti
su 9.151 con feature (13 documenti senza feature). Coesione mediana
0,9747, ponderata 0,943. Il gruppo maggiore ha 11.341 pagine in due
lotti: i gruppi ampi non sono necessariamente singoli tipi documentali.
Snapshot 99,7s, feature 472,2s, clustering 5s, sidecar 1,2s.
Confronto sul campione comune 92/312 (29,5%; l'altra parte
non aveva tutte le evidenze): visual 5 cluster / 41 noise, layout
3 cluster / 48 noise, hybrid 5 cluster / 42 noise. Non è possibile
dichiarare un metodo superiore senza campione visuale più ampio e
ground truth; il layout è scelto per copertura e costo, non per
precisione dimostrata.

Verifica: 12/12 identità di gruppi grandi/piccoli combaciano con
Workspace rev235; sidecar integrity_check ok, 42.862 membership e
129 gruppi. Montaggio anonimo di 25 griglie di feature (5 gruppi ×
5 rappresentanti) mostra somiglianza strutturale visibile, ma un
gruppo comprende solo una banda superiore: potrebbe essere pagine
di copertina o input incompleto, non automaticamente una categoria.
Nessuna verifica semantica/manuale esaustiva delle famiglie.
Artefatti nel folder ignorato `benchmarks/document-similarity-blocco1`:
`report.json`, `page-search.json`, `membership.sqlite`,
`run-marker.json`, `anonymous-layout-sample.png`.
