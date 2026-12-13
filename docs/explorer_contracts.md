# Explorer · contratti osservati (M00)

Baseline: `a57c0ffa142e721eb2889990e3b43ec9b8c1a3f7` (main, M 4.5). Questa è una fotografia statica del codice, non una certificazione dei dati locali. Il piano precedente era stato rimosso in quel commit. L'Explorer già presente è da estendere, non sostituire.

## Inventari e pubblicazioni

| Percorso relativo | Produttore osservato | Campi e lettori | Criterio di validità / destinazione |
|---|---|---|---|
| `<block>/indice.json` | Non trovato tra gli entry point tracciati; confermare il produttore locale | `runs[].folder, config, artifacts, drive_root_id, gruppo, criterio, quesito, quesito_status`; `manifest` opzionale. `pipeline/supervisor.py`, `supervisor_census.py`, `block_events.py` (via supervisor), `tools/consegna/plan.py` | Supervisor usa ordine e prefissi dei folder; delivery verifica confine, config, radici non duplicate/sovrapposte e quesiti coerenti. Futuro catalogo: conservare tutti i campi e ordine/gruppi; non attribuire lotti dal solo nome |
| `<block>/censimento/manifest.json` (percorso indicato da indice.manifest) | Non trovato in Git | Lista di righe; `supported, id, path_ids, employee_id, employee, name, mimeType`. `supervisor_census.census_scopes` e `scan_differences` | Ogni riga supportata deve ricadere in esattamente una radice; nessuna radice duplicata o senza righe. Preservare anche righe non supportate e non attribuite; inventario immutabile vincolato dal manifest |
| `<block>/censimento/inventory.json` | Non trovato in Git | Oggetto root, folders, files, errors; forma confermata localmente; nessun consumatore specifico individuato | Non assimilare a mapping/scan/inventory.json; conservare cartelle, file ed errori |
| `<lot>/pipeline.json` | Config operatore (esempio e schema tracciati) | `pipeline.name, base_output_dir, drive.root_id, steps`; `core/config.py`, `core/paths.py`, runner, consegna; review lo usa anche come marker | Config JSON oggetto, root_id non vuoto, output relativo al config, default output del loader; V2 lot CLI assume artifacts e verifica config dove richiesto. Riusare loader, non copiare impostazioni in due fonti autorevoli |
| `artifacts/scan/included.index.json`, `filtered.index.json` | Scan canonico | files per ID; supervisor confronta employee_id e path_ids; document extraction e consegna consumano gli indici | Non contare cartelle o pagine come PDF; separare filtrati, supportati e mancanti |
| `artifacts/documents/` | Document extraction | `included_documents.index.json`, `excluded_documents.index.json`, manifest/CSV e `docs/` | Catalog Inspector richiede documents/docs; consegna richiede entrambi gli indici; mantenere provenienza |
| `artifacts/events/run_manifest.json` | EventOutputWriter / extraction.versioning | run_id, parser_version, code_fingerprint, input_fingerprint, status, stats; source V2, supervisor, review legacy | Manifest V1 non equivale a puntatore di generazione V2. Non inventare una generazione |
| `artifacts/{parsed,effective,filtered}/run_manifest.json` | semantic/parsing.py, merge.py, downstream.py tramite generation_storage.publish_generation | schema_version, stage, generation, metadata e hash secondo stage; publication, inspection, review, downstream, delivery e Inspector | ID hash di 64 caratteri, directory immutabile, receipt secondo protocollo, verifica checksum e freschezza presso il consumatore. Riutilizzare manifest/generation/receipt_files/current_*; non sommare generazioni |
| `artifacts/integration/`, review | integration/review.py, AI review e service | Pacchetti autorizzati, history, ai-observations.json, revisioni; merge/review/Inspector | Separare input AI, decisioni e risultato pubblicato. Non importare proposte come eventi automaticamente |
| `mapping/scan/inventory.json` | folder_mapping/scan.py | root_id, files; folder_mapping/service.py verifica root_id | Workflow di mapping isolato; non è il censimento operativo di blocco |
| Consegna | tools/consegna/plan.py, service.py, semantic/delivery.py | gruppi, quesiti, regole, indici, filtered corrente | Separare lotto operativo da gruppo di conteggio; mantenere regole e prerequisiti |

La ricerca GitHub su indice.json, censimento, inventory.json, run_manifest.json ed explorer e il tree ricorsivo (527 voci, non troncato) hanno trovato consumatori del censimento ma nessun entry point che scriva l'indice di blocco. Il notebook tracciato è il benchmark OpenAI, non un censimento accertato. I vecchi moduli supervisor/block_events rimangono nel codice, mentre README dichiara rimossi gli entry point storici: non assumere che siano runner attivi. Per M02 verificare prima l'effettivo produttore offline o esterno.

## Riscontro locale del 13 dicembre 2026

Letture diagnostiche dell'operatore, senza contenuti individuali né identificativi reali:

| File | Dimensione (byte) | Forma e cardinalità |
|---|---:|---|
| indice.json | 13.966 | Oggetto; runs: 16 elementi |
| censimento/inventory.json | 6.683.391 | Oggetto; folders: 1.061, files: 8.615, errors: 0 |
| censimento/manifest.json | 10.555.253 | Lista; 8.615 record |

Campi effettivamente osservati (nomi, non valori):

- Indice: inventory_source, manifest, source_url, observed_date, source_root_id, config_count, runs.
- runs[]: folder, drive_root_id, drive_url, source_path, config, artifacts, observed_files, observed_pdf_files, observed_subfolders, quesito, quesito_status, group, group_id, lot, lot_id, employee_parent_id, sublot, expected_employee_folders, criterio.
- Inventario: root, folders, files, errors. Cartelle: mimeType, webViewLink, id, name, modifiedTime, path_names, path_ids, parent_folder_id, target_id. File: gli stessi campi più size.
- Manifest classificato: mimeType, webViewLink, size, id, name, modifiedTime, path_names, path_ids, parent_folder_id, target_id, block, group, group_id, lot, lot_id, sublot, employee, employee_id, employee_folder_id, employee_source, drive_path, review_flags, occurrence_id, supported.

Questa è la forma osservata del primo record, non una garanzia che tutti abbiano le stesse chiavi. Le cardinalità uguali dei file e del manifest non dimostrano una corrispondenza uno-a-uno, unicità di ID/occurrence_id o assenza di duplicati. Zero errori dichiarati non certifica la completezza della scansione. Non confondere numero di file con numero di PDF, pagine o dipendenti.

La ricerca locale PowerShell in src e notebooks ha restituito gli stessi cinque moduli già individuati: folder_mapping/scan.py, folder_mapping/service.py, pipeline/supervisor.py, pipeline/supervisor_census.py e tools/consegna/plan.py. Nessun produttore del censimento operativo è identificato nel perimetro esaminato; non serve ricostruirlo per progettare un import offline. Un eventuale produttore esterno va verificato prima di sostituirlo.

Conseguenze per M01/M02:

- Inventario sorgente e manifest classificato sono livelli distinti; preservare identità, occorrenze, associazioni e classificazioni. Riferimenti a indici grandi con hash e cardinalità, non copie integrali in ogni manifest di lotto.
- Il campo reale è `group`, mentre delivery legge `gruppo` con fallback al primo segmento del percorso. Non cambiare implicitamente il raggruppamento: misurare gli scarti nella baseline/M03 e definire una migrazione esplicita, anche in caso di campi conflittuali.
- I campi `lot_id`, `group_id`, `sublot`, `drive_root_id` e `occurrence_id` appartengono alla provenienza esistente; verificarne cardinalità e stabilità prima di adottarli come identità univoche del nuovo catalogo. Non fondere lotti distinti né deduplicare file durante questo refactoring.
- I metadati di origine, conteggi osservati, errori, associazioni manuali, quesiti, criteri e campi non mappati devono sopravvivere all'import. Nessun valore sensibile va pubblicato nel repository.

## Selettori: comportamento prima della migrazione

| Consumatore | Regola osservata |
|---|---|
| CLI V2, review | integration.review.discover_lots: cammina il tree, considera pipeline.json oppure artifacts con scan/documents/events/parsed, salta i discendenti dopo un marker di lotto; select_lots supporta percorso esplicito, non usa indice.json |
| Supervisor e block_events legacy | indice.runs nell'ordine dato; filtri per prefisso (case-insensitive), start_from |
| Delivery | indice.runs, altrimenti rglob pipeline.json; caso speciale struttura_perimetri.json. Usa config per output e gruppo esplicito o primo segmento. Rifiuta sovrapposizioni |
| Inspector Catalog | os.walk, considera directories con documents/docs; cache elenco 30 s; non segue la selezione operativa dell'indice |

Un gruppo con pipeline.json può nascondere i suoi figli a discover_lots ma non a select_lots esplicito. Un lotto solo configurato può essere assente dal Catalog, una vecchia cartella con documenti presente ma non eleggibile. I due lotti omonimi devono mantenere percorso intero. I 16 lotti e i tre annidati sotto COSENZA sono osservazioni precedenti, da riconfermare in locale senza scansioni PDF.

## Viewer già disponibile

- `src/entry.js` seleziona Explorer per /runs e Inspector per le altre route. `explorer-route.js` usa il percorso relativo (non ID stabile), riconosce stage parsed/effective, to-review, docs/{doc}/pages/{number}, query; non supporta gruppi intermedi come nodi generici. `catalog-view.js` raggruppa per primo segmento e preserva l'ID completo.
- Server: GET /api/lots, /api/explorer, /api/revision, /api/versions, /api/documents, /api/page, /api/pdf, /api/annotations. POST /api/annotations, /api/page-revisions, /api/entity-revisions, /api/merge restano dell'Inspector. Le route esistenti non devono diventare un'API di esecuzione per il tree.
- Catalog usa RLock per lotto, revisioni osservate, letture consistent, DocumentCache limitata (explorer/storage.py). explorer/review.py indicizza una sola generazione richiesta; l'API verifica generazioni storiche e correnti. inspector-cache.js indicizza richieste per revision e TTL, invalidateLot invalida per lotto.
- Il PDF remoto usa identificativo sorgente e cache esistenti; può accedere a Drive. La nuova anteprima generica non deve invocarlo. Note locali conservano fingerprint; revisioni/merge sono azioni esplicite dell'Inspector. Explorer ha già doppia vista, priorità e coda review: riusare i componenti, preservare URL legacy.
- M04 deve introdurre un albero lazy e confinato distinto dalla scansione Catalog: non avviare indicizzazione documenti o PDF a /runs. M05 deve preservare i deep link esistenti.

## Fixture e verifiche riproducibili

`tests/test_explorer_baseline.py` crea solo in tmp_path: due lotti omonimi sotto gruppi, marker config del gruppo, lotto escluso, cartella libera, manifest illeggibile, vecchio lotto senza manifest e pubblicazioni Parsed/Effective con storia e pagina parziale (helper canonico dei test). I manifest block/lot in fixture sono esempi candidati, ignorati dai lettori attuali; non sono un contratto già accettato. Verifica le divergenze, non le congela come comportamento desiderato dopo M03.

```powershell
python -m pytest -q tests/test_explorer_baseline.py tests/test_explorer.py
python -m pytest -q tests/test_config_paths.py tests/test_semantic_pipeline.py tests/test_pipeline_runner.py
python -m pytest -q tests/test_integration_review.py tests/test_consegna_blocco.py tests/test_shift_pipeline.py
python -m pytest -q tests/test_inspector_refresh.py tests/test_inspector_remote_pdf.py
node --test tools/page-inspector/tests/explorer.test.js
npm --prefix tools/page-inspector run build
git diff --check
```

Per la verifica locale del censimento: dalla radice, `git grep -n -e 'indice.json' -e 'inventory.json' -e 'censimento'` e `git ls-files`; per gli script non tracciati limitare la ricerca alle directory sorgenti, non agli artefatti. Controllare soltanto forma, numero record, chiavi e riferimenti relativi degli indici locali (non stampare ID Drive, nomi o righe). Confrontare i totali dei quattro selettori e i gruppi, senza aprire PDF o JSON documentali. Registrare risultati e scarti in questo documento prima di chiudere M00. I test runtime non sono stati eseguiti in questa sessione GitHub; nessun esito è presunto.
