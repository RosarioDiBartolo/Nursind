# Analyze Documents: API storico read-only

La sidecar per blocco è `runs/diagnostics/analyze-documents/<slug>/analysis.sqlite`, schema `nursind.analyze_documents.v1`. Sono riconosciuti solo i blocchi registrati nel catalogo Workspace, Blocco 1 / Blocco 2-input, con slug fissi. Le API non inizializzano, scrivono o rilanciano alcun job. Le richieste sono GET autenticate tramite la sicurezza esistente, no-store.

## Endpoints

Tutti sotto `/api/workspace/analysis/` con `block` obbligatorio.

- `status`: ultimo job (oppure `job_id` specifico), `NOT_STARTED` se non esiste ancora, snapshot revision e summary; completamento analisi non indica copertura completa.
- `jobs`: paginazione `offset`, `limit` (max100), ordinamento created/job_id desc.
- `pages`: `job_id` (default ultimo), `status`, `lot` facoltativi, `offset`, `limit` (max200); ordinamento lot/ref stabile. Stessa selezione anche per pagine READY, HOLD, incomplete. Le letture di job attivo vedono gli ultimi checkpoint committati, non una transazione a metà; per pagine successive il client conserva job_id.
- `history`: `job_id`, `lot`, `ref`, `offset`, `limit` (max100): storia iterazioni e identità esatta pagina.
- `iteration`: `job_id`, `lot`, `ref`, `iteration` (base anche 0), `kind` facoltativo, `offset`, `limit` max200. Restituisce summary, counts per kind, evidenze separate e next_offset. Il payload per evidenza è mantenuto integro; nessun contenuto inventato. Risposta evidenze limitata a 4 MiB di JSON grezzo; usare next_offset.

## Identità e visualizzazione

`job.snapshot_status` distingue revisione corrente e storica. `freshness` della singola pagina confronta PDF/source SHA, layout revision, digest della pagina Effective, chiave composizione/proiezione, manifest canonico e identità documento. Solo `overlay_allowed=true` consente di sovrapporre le box normalizzate al documento corrente; storico o divergente è consultabile come evidenza senza sovrapposizione ingannevole. Un cambio di revisione non correlato mantiene l'identità della pagina se tutte le prove corrispondono. Il contratto upstream usa `upright_layout_normalized_top_left`; bbox attesa, area cercata, osservata e recuperata restano livelli distinti e opzionali. Nessun token trovato non equivale a cella vuota verificata.

Ogni evidenza restituita verifica `evidence_id=fingerprint([kind,payload])`; l'API verifica l'output dell'iterazione con il summary canonico e gli ID ordinati quando <=20000 (altrimenti digest registrato, non verificato). Input digest registrato, non ricostruito senza tutti i receipt. Errori di schema, checksum o identità falliscono in modo chiuso; nessun fallback a risultati vecchi o ad altri blocchi.

L'Explorer può separare navigazione job/iterazioni da filtri operativi esistenti. Caricare history solo sulla pagina scelta; non leggere tutte le pagine né tutto l'OCR. Visualizzare i diversi tipi di evidenza con toggle indipendenti e mantenere la revisione manuale attuale.

## Encoding compatto e immagine vincolata

`metadata.evidence_encoding=json-or-zlib-v1` consente payload UTF-8 JSON compressi zlib (BLOB) accanto a JSON testuali. Il digest usa identico payload decodificato, non i byte compressi. Decodifica con limite 8 MiB e rifiuto stream troncati, appesi o troppo grandi, risposta paginata 4 MiB.

Per le sole overlay storiche, la normale GET `/api/thumbnail` supporta i due parametri opzionali congiunti `expected_source_sha256` e `expected_layout_revision`, solo con `layout_source=semantic&orientation=ocr`. Verifica l'identità della sorgente e layout congelato utilizzato esattamente nella stessa operazione di rendering; mismatch/rotazione ignota restituisce errore, mai immagine con box disallineate. Le richieste esistenti senza i due parametri non cambiano.

Il manifest Workspace è metadato locale fidato, distinto dai payload di evidenza. La verifica canonica del suo SHA ammette fino a 64 MiB senza modificare i limiti di trasporto/decompressione delle evidenze. Manifest invalido o non corrispondente conserva lo storico ma non abilita le overlay.

Per le richieste immagine vincolate all'analisi, `rotation_ccw` deve essere esplicitamente 0/90/180/270; assenza o null non sono una prova di orientamento zero. La pagina mantiene lo storico consultabile con `freshness.status=orientation_unverified`, `overlay_allowed=false`, pur con source/layout/Effective e manifest identici. Le normali thumbnail non vincolate non cambiano.

## Rianalisi append-only e confronto

La sidecar separata reanalysis.sqlite (schema nursind.analysis_reanalysis_bridge.v1) non modifica il job base. GET /api/workspace/analysis/reanalysis elenca i risultati per block, job_id, lot, ref, paginati. /reanalysis/result richiede anche result_id, accetta section (searches, derived_hypotheses, gap_transitions, gap_transition_rollup, candidate_changes, receipt_decisions, receipt_witnesses), offset/limit (max200). L'API verifica identità job/pagina, indice checksum dell'iterazione base1, predecessor, ID risultato, output canonico, link immediato precedente; i risultati restano proposte non ammesse (publication=none, canonical_changes=0). Il digest di stimolo è registrato, non ricostruito senza tutti i receipt.

Le ricevute originali sono controllate in sola lettura dentro la directory diagnostica, fino a 128 file e 32 MiB complessivi per risultato/sezione; file mancanti, modificati, ambigui o oltre budget rimangono esplicitamente non verificati. Non vengono restituiti percorsi assoluti. Nessuna sovrapposizione fisica automatica dalla rianalisi. Il confronto usa le box esplicite delle iterazioni, assi schematici delle regioni cercate e variazioni candidate/lacune diagnostiche. Se una porzione non è caricata, non inferire rimozioni o chiusure.
