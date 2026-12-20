# S3 — Parsed nel Workspace

## Lettura per S4–S7

`Workspace.read_parsed(lot, document_id=None)` restituisce la coppia documenti e manifest in una singola transazione, anche per i lotti importati. Verifica gli hash prima di restituire i dati. Le correzioni rimangono in `sources`. Per una consegna usare i controlli di `workspace.delivery`, che verificano anche i checkpoint e le proiezioni.

I lettori che partono dalla cartella possono usare `current_parsed(root)`, `read_documents(root, 'parsed', info)` e `read_page(root, 'parsed', document_id, page_ref, info)`. Il manifest con `storage=sqlite` identifica la revisione del DB. Non risolverlo come cartella di generazione. Il file `parsed/run_manifest.json` rimane per discovery e consumatori pre-S7.

## Import e ripresa

- Su una copia coerente del blocco, usare l'import Workspace esistente per acquisire Parsed senza avviare Extract o Parse. Verifica identità della generazione, checksum e ricevuta sorgente. In assenza della ricevuta storica servono gli originali V1 corrispondenti. L'adozione con `--adopt-existing` permette di sigillarli prima dell'import. Ripetere lo stesso import lascia intatte le correzioni. Per una generazione diversa usare sync.
- Parse sui lotti S2 usa le ricevute Extract e i checkpoint pagina. Ogni documento viene scritto insieme alla conferma nel lotto interno `:parse:<hash>`. La transazione di attivazione applica il delta, conserva le correzioni compatibili e registra le altre in `detached_sources`. Fino a quel momento il Workspace mantiene la versione precedente. Il marcatore pending blocca la consegna anche tra commit e aggiornamento del manifest.
- Dopo un arresto rilanciare lo stesso Parse in Resume. Verify controlla anche le unità completate. Per errori definitivi correggere l'input e invalidare le unità interessate tramite il coordinatore S1. Per un tentativo legacy già pronto usare `--recover-publication`.
- Per il ripristino fermare gli scrittori e ripristinare insieme il backup SQLite coerente e gli artefatti della stessa revisione. Creare il backup con SQLite Backup API o a database chiuso e WAL consolidato. Verificare su copia con `read_parsed`, `sources`, `detached` e `compose` prima di riattivare la consegna.

## Limiti e prove

La pubblicazione CSV/JSONL rimane per input standalone senza inventario S2 e recupero legacy. La migrazione conserva generazioni e ricevute precedenti. Il percorso di prova AI che copia cartelle di generazione richiede adattamento separato. D2 resta separato dalla parità S3.

Le fixture di `tests/test_s3_parsed.py` confrontano tutti i campi persistiti, compresi ordini, eventi, gap, classificazioni, ancore e provenienza. Coprono anche il secondo import, il ripristino su copia, le correzioni, il rifiuto di una ricevuta alterata, la rimozione, l'interruzione prima del commit e la ripresa. Le prove offline non misurano il picco di memoria della prima attivazione su un blocco reale.
