# Configurazione di pipeline.json

Lo schema canonico è [`pipeline.schema.json`](../pipeline.schema.json).
L'esempio completo è [`pipeline.example.json`](../pipeline.example.json).
Il file personale `pipeline.json` resta escluso da Git.

## Struttura

- `$schema`: `./pipeline.schema.json`, per suggerimenti e validazione negli editor compatibili.
- `pipeline.name`: etichetta facoltativa per log e report; non influisce sui percorsi di output.
- `pipeline.base_output_dir`: directory esatta dei risultati, predefinita `output`. I percorsi relativi sono risolti dalla cartella del file di configurazione; i percorsi assoluti sono usati direttamente. Il nome della pipeline non viene aggiunto.
- `drive.root_id`: unico campo obbligatorio; ID non vuoto della cartella Google Drive.
- `drive.folder_name`: etichetta locale usata se manca `pipeline.name`. Sono supportati anche gli alias `drive.name` e `drive.root_name`, in questo ordine. In assenza di queste etichette si usa il nome della cartella della configurazione; il caricamento non accede a Drive.
- `steps`: opzioni facoltative dei singoli passaggi. I valori omessi usano i default descritti nello schema.

Esempio per tenere configurazione e risultati nella stessa cartella:

```json
{
  "pipeline": {"base_output_dir": "artifacts"},
  "drive": {"root_id": "ID_CARTELLA_DRIVE"}
}
```

```text
conteggio/
  pipeline.json
  artifacts/
    scan/
    documents/
    events/
    shifts/
    enrichment/
    aggregation/
```

`"."` scrive le directory degli step accanto al config; `"../artifacts"` usa una
cartella sorella. Un percorso relativo passato a `--config` parte dalla directory
corrente. Una volta individuato il config, gli output relativi dipendono soltanto
dalla sua posizione. Senza `--config` si usa ancora il `pipeline.json` alla radice
della repository.

Per riprendere un conteggio esistente, `base_output_dir` deve puntare direttamente
alla directory che contiene già `scan/`, `documents/` e gli altri step. I file
esistenti non vengono trasferiti automaticamente. `output/` e `artifacts/` alla
radice sono escluse da Git; altre basi personalizzate richiedono una propria
regola se si trovano nel repository.

## Opzioni dei passaggi

Lo schema elenca tipi, limiti e default di tutti i parametri letti dal runner.
`extract_documents.ocr.enabled` è `false` per default: impostarlo a `true` per usare RapidOCR PP-OCRv5 Mobile sui documenti che lo richiedono.
`ocr.engine: "tesseract"` seleziona esplicitamente il motore precedente; `ocr.fallback`
(default `true`) abilita il fallback Tesseract. `ocr.gpu` è `false` per default;
`ocr.threads` controlla i thread ONNX CPU (default 1).
`extract_documents.limit` uguale a `0` non limita il numero di documenti.
`download_workers: null` lascia la scelta al comportamento predefinito del motore di estrazione.
`task_engine: true` abilita il registro persistente e il parallelismo per intervalli
dei PDF lunghi. `page_parallel_threshold` (32) è la soglia in pagine;
`page_batch_size` (16) è la dimensione degli intervalli. Tutti condividono
`extract_workers`; servono almeno due worker per elaborare intervalli contemporanei.
Vedi [esecuzione dei task](task_execution.md) per ripresa e invalidazione.
`summarize_shifts.format` accetta `csv` o `json`; gli anni e `min_hours` possono essere `null` quando non si vuole applicare un filtro esplicito.

`clean_shifts_export` e `turni_custom_counts` configurano strumenti opzionali, eseguiti separatamente dai sette passaggi canonici. Aggiungerli a `steps` non li avvia automaticamente.

## Validazione

Gli oggetti rifiutano campi sconosciuti nello schema, così l'editor può segnalare errori di battitura. I default sono descrittivi: lo schema non modifica il file.
Il collegamento `$schema` abilita la validazione nell'editor; il programma conserva i propri controlli esistenti e non applica automaticamente l'intero JSON Schema durante l'avvio.
Non inserire credenziali nel file: continuano a essere lette dall'ambiente o da `.env`.
