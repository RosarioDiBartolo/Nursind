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
pubblicazione non è abilitato.

```powershell
python src/scripts/cleanup_generations.py --run "runs/Blocco 2-input" --dry-run
python src/scripts/cleanup_generations.py --run "runs/Blocco 2-input"
python src/scripts/cleanup_generations.py --run "runs/Blocco 2-input" --lot CATANZARO --json
```

L'anteprima non rimuove artefatti (può creare i normali file di lock).
Il cleanup controlla i checksum degli stati attivi prima di rimuovere qualsiasi
candidato di un lotto. Se un manifest è assente, corrotto, legacy o riferisce
un parent non più attivo, oppure il parser ha una pubblicazione pendente,
il lotto viene conservato e segnalato. Aggiornare merge/filter se necessario;
non occorre rieseguire OCR. Directory sconosciute, symlink e junction non
sono seguite. Un errore di cancellazione è segnalato come rinviato e il
comando può essere ripetuto. I byte sono la dimensione logica dei file,
non lo spazio fisico misurato dal filesystem.

I link alle generazioni storiche non sono garantiti dopo il cleanup.
L'Explorer può continuare a visualizzare gli stati attivi.
