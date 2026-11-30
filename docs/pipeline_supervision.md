# Supervisione Blocco 2

```powershell
.venv/Scripts/python.exe src/scripts/pipeline_supervisore_b2.py --dry-run
.venv/Scripts/python.exe src/scripts/pipeline_supervisore_b2.py
```

Legge i lotti da indice.json, senza rigenerare il censimento. Esegue soltanto
run_pipeline, uno step alla volta, da scan a filter_midnight. Nessuna consegna.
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
