# Pubblicazione dei gap geometrici

Il generatore conserva le osservazioni grezze. Prima di pubblicare l'overlay di
Explorer, il worker verifica le nuove segnalazioni e quelle cambiate rispetto
alla cache precedente. Una descrizione con codice numerico tra parentesi può
occupare la zona Timbrature. Il filtro considera solo le corsie ricavate da
esempi ripetuti e richiede una cella giornaliera delimitata dalle intestazioni
stampate. Mantiene i casi con segnali di orario, direzione, sovrapposizione
o evidenze in conflitto. Non modifica eventi, stato della pagina o revisioni.

Per riesaminare una selezione alla stessa revisione, passare le coppie
`(lot, ref)` a `refresh_once(workspace, revision, scope=...)`. La selezione
deve essere presente nel censimento. Il worker usa il blocco esclusivo della
cache e convalida i digest prima della sostituzione. L'archivio della versione
precedente è in `.geometry-gaps-history`. Conservare il digest originale
prima della normale rotazione dell'archivio. Un ripristino deve verificare
revisione, ricevuta, digest e assenza di modifiche successive. Mai sostituire
la cache di una revisione nuova con un archivio di una revisione precedente.

Il comando interno `python -m core.workspace.geometry_cache_refresh` richiede
`--workspace` e `--revision`. L'output predefinito è un riepilogo breve.
Per il precedente output strutturato usare `--json`, come fa il controller.
`--verbose` abilita la diagnostica su stderr. Gli errori restituiscono codice 1.
