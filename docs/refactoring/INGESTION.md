# S2 — Inventario e originali PDF

## Interfacce per S3

- `core.drive.scan.inventory.read_inventory(artifacts)`: inventario incluso/escluso, root, report e completezza. Se non ancora migrato legge gli indici legacy senza modificarli. `require_complete=False` è riservato alla diagnostica; durante una scansione incompleta restituisce l'ultima fotografia pubblicata e `complete=False`.
- `core.documents.checkpoint_runtime.resolve_document(artifacts, file_id)`: ricevuta della singola assegnazione Extract completata con lotto, revisione, SHA-256, JSON, numero di pagine, versioni OCR effettive e percorsi verificati. Le pagine fisiche sono `(source_sha256, page_no)` con numero a partire da 1; non deduplicare le assegnazioni logiche.
- `core.documents.pdf_sources.source_store(artifacts).resolve(sha256)`: PDF verificato oppure `None`, senza rete. Nessun percorso del client è usato come identità. Il resolver Explorer e Review usano lo stesso archivio.
- `core.documents.checkpoint_runtime.run_checkpoint_extract(config, offline=True)` usa `OfflineSources.resolve` per collegare le assegnazioni pendenti alle ricevute Collect. Per verificare anche i completati usare `--verify`. [Comandi e riparazione](../ingestion.md#offline-extraction).

## Esecuzione

Scan e Extract sono adapter registrati in `CHECKPOINT_ACTIONS`. Scan conserva in SQLite `scan_inventory`, `scan_items`, `scan_plans` e il risultato delle singole cartelle nel ledger S1. Una scansione incompleta non conferma rimozioni. Una scansione completa registra atomicamente il piano Extract; la normale ripresa non ispeziona gli artifact completati. `--verify` verifica le ricevute, recupera un PDF mancante/corrotto tramite l'hash del documento esistente, senza avviare OCR o parser se il documento è riutilizzabile. `--refresh` su Scan scopre revisioni Drive e rimozioni; su Extract verifica i risultati e rileva modifiche alle fonti locali. Per le fonti Drive eseguire Refresh di Scan prima di Extract. Le opzioni di riprocessamento esplicito mantengono il comportamento precedente.

Gli originali vengono salvati in `runs/sources/<sha256>.pdf` (per scope autonomi nella radice condivisa del Workspace). I file sono validati come PDF prima della pubblicazione atomica. Le ricevute `.refs` conservano l'associazione revisione Drive/membro ZIP → hash, non una seconda copia dei PDF. Il coordinatore adotta su richiesta gli snapshot legacy `.tasks/sources` e li rimuove dopo l'import; gli archivi ZIP intermedi usati vengono rilasciati. Explorer adotta anche le vecchie copie `.pdf-cache` quando corrispondono esattamente all'hash richiesto. Non cancellare indiscriminatamente cache storiche non ancora migrate.

Gli indici Scan non vengono più pubblicati dal percorso operativo; il report JSON rimane una proiezione diagnostica. Indici Extract, manifest CSV, documenti OCR e checkpoint pagina restano sul disco finché S3/S7 completano la migrazione. L'API di inventario condivisa è usata da Parse, diagnostica e Delivery. Fino a S3 la consegna Workspace verifica che il fingerprint degli input Parsed corrisponda ai risultati Extract attivi.

**Limiti:** per storici senza hash non esiste prova del legame fisico OCR/PDF; non vengono certificati come fonti verificate, ed Extract deve produrre un risultato con hash. Gli strumenti legacy non operativi di censimento/mapping e i lettori del report JSON restano isolati; ritiro finale in S7. Nessun test ha contattato Drive reale o elaborato PDF di produzione.
