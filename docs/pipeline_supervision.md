# Supervisione Blocco 2

```powershell
.venv/Scripts/python.exe src/scripts/pipeline_supervisore_b2.py --dry-run
.venv/Scripts/python.exe src/scripts/pipeline_supervisore_b2.py
```

Per elaborare tutti i lotti e recuperare le lacune a fine blocco:

```powershell
.venv/Scripts/python.exe src/scripts/pipeline_supervisore_b2.py --defer-gaps
```

Questa modalità riusa i documenti locali quando indici e manifest coprono
la scansione, conserva i blocchi diagnostici nel rapporto e prosegue sulle
lacune di lettura. Un errore tecnico ferma gli step dipendenti del lotto.
Il ciclo passa al lotto successivo. A fine esecuzione
`Supervisione/lacune_da_rivedere.csv` elenca lotto, ID Drive, dipendente,
file, pagina e motivo. Una riga di lotto senza ID segnala un passaggio
tecnico da completare. Le righe di file senza pagina includono i file
senza eventi da verificare.

Legge i lotti da indice.json, senza rigenerare il censimento. Esegue soltanto
run_pipeline, uno step alla volta, da scan a summarize_shifts. Per fermarsi
al filtro usare `--through filter_midnight`. Con lo stesso comando dopo
un'interruzione, il supervisore verifica firme e output, ritenta lo step
incompleto e riprende quelli dipendenti. La consegna aggregata ha un comando separato.

Nel Blocco 2 il manifest del censimento verifica per ID Drive sia i file sia
le associazioni ai dipendenti. Un PDF filtrato per nome o cartella conta come
esclusione esplicita. Una differenza fra scansione locale e censimento sui PDF
richiede una nuova scansione del lotto. Le immagini censite e assenti dalla
scansione PDF entrano nel CSV di revisione con il riferimento al file.
Gli output del mapping non sono considerati completamenti della pipeline ordinaria.

Gli errori minori vengono registrati come warning e non fermano il lotto:
frammenti di pagina, pochi movimenti non risolti, singole pagine senza eventi.
Le assenze possono legittimamente produrre zero timbrature.

Restano bloccanti gli errori di esecuzione, scan incompleti, assenza estesa di
documenti (oltre il 5%), movimenti non risolti estesi (oltre il 15% delle righe
considerate), perdita estesa di date e incongruenze tra CSV/report/sorgenti.
Il filtro deve conservare esattamente le righe tra output pulito e scarti.
La copertura delle righe non rappresenta l'accuratezza.

Le firme e lo stato persistono in artifacts/.supervisor/state.json. I documenti
mancanti vengono recuperati selettivamente, conservando quelli gia disponibili.
Un aggiornamento dello scan invalida gli step dipendenti. I checkpoint delle
pagine restano affidati al motore documenti esistente.

Supervisione/report.json contiene stati, log, statistiche e warning. I lotti
terminati con lacune sono completed_with_warnings, non dichiarati privi di errori.
Il codice di uscita 2 indica un blocco tecnico o una perdita estesa.
--only e --start-from permettono selezioni per prefisso; prefissi inesistenti
producono un errore esplicito. Il piano non certifica i risultati.

Le estensioni OCR sperimentali e le trascrizioni particolari sono state archiviate
sotto Supervisione/esperimenti-archiviati e non fanno parte del codice attivo.

## Solo Extract Events

`--events-only` riusa gli artefatti di Extract Documents e non avvia scan, OCR o fasi successive. `--retry-incomplete` riguarda i lotti con una pubblicazione incompleta; `--force` ripubblica tutti i lotti selezionati riusando checkpoint compatibili.

## Solo pagine non complete

```powershell
python src/scripts/pipeline_supervisore_b2.py --block "runs/Blocco 2-input" --events-only --only-incomplete-pages --dry-run
python src/scripts/pipeline_supervisore_b2.py --block "runs/Blocco 2-input" --events-only --only-incomplete-pages
```

La selezione avviene **per pagina**, non per documento. `COMPLETE`,
`EMPTY_VALID` e `NON_ATTENDANCE`, senza revisione o errore, vengono conservate
quando l'input è identico; tutte le altre pagine e quelle nuove vengono
elaborate. Per input modificati, l'identità del documento intero è usata
perché la data può dipendere dalle altre pagine del documento. Le pubblicazioni
legacy senza hash per documento devono avere la stessa impronta complessiva
degli input; altrimenti serve una nuova elaborazione completa.

Le pagine conservate provengono dai CSV e dal JSONL pubblicati, non richiedono
i vecchi checkpoint. Il manifest mantiene `page_parser_runs` e
`retained_parser_runs`, cosicché l'Inspector mostri la versione effettiva
della pagina. Un lotto con versioni miste non è globalmente aggiornato.
Una successiva esecuzione normale uniforma la versione. L'opzione non è
compatibile con `--force`. In alternativa si può impostare
`steps.extract_events.only_incomplete_pages: true` nella configurazione;
togliere l'opzione per un run completo.

Il piano mostra i conteggi delle pagine da conservare/riprovare quando gli
input sono identici alla baseline. Il rapporto finale distingue
`pages_retained`, `pages_reparsed` e `pages_checkpoint_reused`.
Una pubblicazione incoerente/mancante è rifiutata, senza sovrascrivere
gli output esistenti. I retry usano checkpoint separati per la generazione
di partenza e riprendono solo il lavoro interrotto.


### Rilanci selettivi e sincronizzazione Drive

Il comando con `--only-incomplete-pages` può essere rilanciato: conserva le
pagine complete e invariate anche di parser precedenti, mantenendone la
provenienza, e riprova quelle incomplete. Un report precedente rimasto indietro
non impone un run completo se CSV, manifest ed evidenze superano i controlli
di coerenza; il nuovo run ripubblica anche il report aggiornato.
Report, manifest ed eventi sono pubblicati nella stessa transazione con rollback.
La cartella `.publication` viene mantenuta e svuotata, evitando di rimuovere
la directory che Windows/Drive può tenere occupata. Un errore di pulizia dopo
il commit è un warning e viene riprovato al rilancio. File mancanti o evidenze
incoerenti continuano a bloccare il riuso selettivo.

## Modalità semantica (V2)

```powershell
.venv/Scripts/python.exe src/scripts/pipeline_supervisore_b2.py --semantic-v2 --block "runs/Blocco 2-input" --dry-run --through filter_midnight
```

La modalità V2 usa gli step Parse Documents, Merge Integrations e Filter
Midnights effettivo. Il piano verifica le generazioni correnti; se la
pubblicazione legacy è valida ma manca quella semantica, può usare la
migrazione senza rieseguire il parser. Gli step di conteggio condividono le
opzioni della V1 ma usano directory per generazione. Lo stato V1 non viene
riutilizzato né sovrascritto. La revisione esterna resta esplicita e il rapporto
riporta i Gap Report canonici; il vecchio CSV di revisione del supervisore è
riservato alla V1. La modalità è opt-in fino alla verifica di equivalenza.
