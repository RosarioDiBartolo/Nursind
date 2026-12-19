# Configurazione centralizzata per blocco

Ogni blocco operativo contiene `manifest.json` e `config.json`. Ogni lotto contiene
un piccolo `manifest.json`. Gli artifact sono sempre in `<lotto>/artifacts`.
I file operativi sotto `runs/` non vengono versionati.

```text
runs/Blocco 1/
  manifest.json
  config.json
  Bologna/
    manifest.json
    artifacts/
  Pisa AOUP/2024/
    manifest.json
    artifacts/
```

Manifest del blocco:

```json
{"type": "block", "name": "Blocco 1"}
```

Manifest del lotto (identita e perimetro di consegna):

```json
{
  "type": "lot", "name": "Pisa AOUP 2024", "drive_root_id": "ID_DRIVE",
  "delivery_group": "Pisa AOUP", "counting_rule": "P N MF"
}
```

`question_file` opzionale e relativo al lotto (default `Quesito.md`);
`question_status` conserva lo stato documentale. `census_manifest` opzionale
nel blocco punta al censimento storico. Le cartelle intermedie sono semplici
raggruppamenti e non devono duplicare l'identita dei lotti.

`config.json`:

```json
{
  "steps": {
    "scan": {"workers": 8},
    "extract_documents": {"extract_workers": 4, "ocr": {"enabled": true, "threads": 1}}
  },
  "overrides": {
    "Pisa AOUP/2024": {"extract_documents": {"ocr": {"threads": 2}}}
  }
}
```

Le eccezioni sono keyed dal percorso relativo canonico del lotto (`/` anche su
Windows). La fusione e ricorsiva: gli altri campi OCR restano ereditati. I valori
omessi usano i default del motore. Lo [schema del config](../block-config.schema.json)
riferisce le opzioni degli step gia documentate nello [schema delle opzioni](../pipeline.schema.json).
Il resolver non accede a Drive e non scrive file. Non ammette override su lotti non
dichiarati. CLI, Review, benchmark, consegne e Workspace condividono la discovery;
Workspace conserva gli ID relativi agli artifact per non cambiare URL e registrazioni.
I vecchi snapshot isolati senza manifest sono ancora leggibili fuori dai blocchi
dichiarati, ma non possono essere eseguiti come lotti configurati.

## Migrazione offline

Fermare pipeline, server e altri scrittori/readers che elaborano il blocco prima
della migrazione. Eseguire prima il piano in sola lettura:

```powershell
python src/scripts/migrate_manifests.py --run "runs/Blocco 1"
python src/scripts/migrate_manifests.py --run "runs/Blocco 1" --apply
python src/scripts/run_pipeline.py --run "runs/Blocco 1" --dry-run --through parse_documents
```

La migrazione usa l'indice precedente solo come input storico (mai per la nuova
discovery), sceglie i valori comuni piu frequenti e mantiene le eccezioni nel config.
Prima di rimuovere i file precedenti confronta impostazioni effettive, percorso,
nome, ID Drive, insieme dei lotti e gruppi/quesiti di consegna. L'inventario originale
rimane come evidenza non operativa in `diagnostics/manifest_migration_inventory.json`.
Non tocca documenti, generazioni Parsed/Effective/Filtered o integrazioni.
Non lancia OCR, parsing o chiamate Drive. Non sovrascrive una migrazione precedente. Se la rimozione dei vecchi file fallisce dopo la verifica, il risultato e parziale (exit 2) e indica i file rimasti.
`--json` restituisce il risultato completo; il default e un riepilogo.

Lo standalone `map_drive.py --config mapping-config.json` e i demo isolati possono
ancora caricare una configurazione esplicita con lo schema storico delle opzioni;
non rappresentano una configurazione per lotto operativo. Il runner canonico non
accetta piu `--config`.
