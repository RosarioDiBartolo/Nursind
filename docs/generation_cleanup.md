# Cleanup delle generazioni semantiche

Le generations rimangono il meccanismo di pubblicazione immutabile.
Il cleanup conserva solo la generazione indicata da ciascun manifest attivo
(Parsed, Effective, Filtered) e il source receipt del Parsed attivo.
Non modifica manifest, integrazioni, osservazioni AI, documenti sorgente,
checkpoint, consegne o semantic_shifts.

**Prima del cleanup fermare tutti i processi che leggono o scrivono gli
artefatti, incluso Explorer, consegne e script esterni.** Il lock del parser e
i lock di pubblicazione proteggono dai writer concorrenti, ma i lettori
esistenti non mantengono tutti un lease per la durata della lettura.
Per questo motivo il cleanup automatico in background o dopo ogni singola
pubblicazione non è abilitato per impostazione predefinita. Con gli altri
lettori fermi, è possibile richiedere esplicitamente il cleanup al termine
di ogni lotto elaborato:

```powershell
python src/scripts/run_pipeline.py --run "runs/Blocco 2-input" --steps merge_integrations,filter_events --cleanup-generations
python src/scripts/filter_events.py --run "runs/Blocco 2-input" --cleanup-generations
```

Per liberare spazio senza eseguire le fasi della pipeline:

```powershell
python src/scripts/cleanup_generations.py --run "runs/Blocco 2-input" --dry-run
python src/scripts/cleanup_generations.py --run "runs/Blocco 2-input"
python src/scripts/cleanup_generations.py --run "runs/Blocco 2-input" --lot CATANZARO --json
```

L'anteprima non rimuove artefatti (può creare i normali file di lock).
Il cleanup controlla i checksum degli stati attivi prima di rimuovere qualsiasi
candidato di un lotto. Se un manifest necessario è assente, corrotto o legacy,
oppure il parser ha una pubblicazione pendente, il lotto viene conservato e
segnalato. Un semplice disallineamento Parsed/Effective/Filtered invece
non blocca il cleanup: le generazioni attive rimangono intatte e i riferimenti
ai parent obsoleti sono soltanto indicatori di freshness. Il report JSON
riporta le fasi direttamente disallineate in stale_stages. Merge/filter
restano necessari prima del consumo delle fasi obsolete, non per il cleanup;
non occorre rieseguire OCR. Directory sconosciute, symlink e junction non
sono seguite. I file obsoleti vengono rimossi indipendentemente prima di
rimuovere le directory vuote. Su Windows viene rimosso l'attributo ReadOnly
delle sole directory obsolete candidate alla cancellazione; le directory
attive non sono modificate. Accessi negati temporanei vengono ritentati;
un errore persistente lascia soltanto i residui non rimovibili, segnalati
come rinviati. Il comando può essere ripetuto e non modifica le ACL.
Il conteggio dei byte include i file effettivamente rimossi anche da una
generazione parzialmente eliminata: è la dimensione logica dei file, non
lo spazio fisico misurato dal filesystem.

L'Explorer non offre più navigazione o pin delle generazioni storiche.
I vecchi URL dell'interfaccia risolvono lo stato corrente; gli hash interni
rimangono token di consistenza tra elenco, dettaglio e revisione manuale.
Il cleanup non modifica i risultati della pipeline: un errore di cleanup
successivo alla pubblicazione è riportato separatamente in cleanup_errors.
