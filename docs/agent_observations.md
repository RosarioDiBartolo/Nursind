# Osservazioni degli agenti e revisioni degli eventi

Il contratto pubblico è `nursind.observations.v2`. Un agente legge il PDF e
restituisce osservazioni; l'orchestratore assegna pagina, revisione e digest.
Le osservazioni sono immutabili e non modificano le entità del parser.
Lo schema JSON è in [schemas/nursind.observations.v2.schema.json](schemas/nursind.observations.v2.schema.json).

## Percorso diretto: parser + osservazioni → Effective Documents

Il comando `apply` sceglie esplicitamente la policy AI > parser per associazioni
univoche, senza passare da collect o scrivere revisioni nello storico:

```powershell
.venv\Scripts\python.exe src\scripts\review.py apply "runs/openai-benchmark-local/openai-gpt61terra-five-pages-period-position-v1/observations.json" --package "runs/review-blocco-2.zip" --run "runs/Blocco 2-input" --out-run "runs/ai-review-five-pages-pilot"
```

`--out-run` crea una prova separata dei lotti coinvolti, senza copiare i PDF:
snapshot della generazione parser immutabile e dello storico gia accettato.
Le generazioni parser possono condividere i file tramite hard link: non editarli.
Senza `--out-run`, pubblica negli `effective` dei lotti originali.

Il manifest del pacchetto assegna pagine e lotti; pagina, digest e revisione
devono corrispondere al parser corrente. Copie di risposta identiche sono ignorate,
copie discordanti rifiutate. I versi mancanti sono completati per pagina con la
regola documentata nel benchmark, senza cambiare quelli letti. Il periodo AI
univoco prevale sul periodo parser per derivare la data dal giorno; senza periodo
AI si usa il periodo parser solo se univoco. Una data direttamente osservata
prevale sulla derivazione. Giorni mancanti e date impossibili restano irrisolti.

La copia per lotto e salvata in `artifacts/integration/ai-observations.json`.
Questo e un input del merge, non una raccolta CSV o un'approvazione per evento.
Il merge conserva le integrazioni precedentemente accettate. Le nuove letture
sono confrontate una a una: coincidenze conservano l'evento parser; stesso giorno,
data/ora o posizione sufficientemente sovrapposta individuano possibili aggiornamenti;
eventi nuovi risolti vengono aggiunti. Piu candidati, piu letture sullo stesso
evento e collisioni cronologiche impediscono l'applicazione della modifica.
Eventi gia integrati, revisionati o esclusi restano protetti. Nessuna cancellazione
e generata soltanto perche l'AI non ha osservato un evento del parser.

Le coordinate restano dichiarate e non verificate: un'associazione univoca non
certifica la correttezza della lettura. Errori, pagine parziali e troncamenti non
modificano gli eventi. Le lacune e la qualita parser non sono chiuse automaticamente.

Gli output sono quelli canonici: `effective/run_manifest.json` e la generazione
con documenti JSON, `events.csv`, `pages.csv` e `merge_report.json`. Il JSON conserva
`ai_evidence`, conferme AI, valori precedenti e provenienza degli attributi, incluso
metodo della data e del verso; il CSV espone `source_origin` e riferimenti evento.
`24:00` conserva giorno e ora documentali, con timestamp alla mezzanotte successiva.

Il manifest lega parser, storico, digest delle osservazioni e versione della policy.
Rilanciare sugli stessi input riusa la generazione, senza duplicare gli eventi.
Un risultato cumulativo puo aggiungere pagine; uno piu piccolo che perderebbe
pagine AI gia applicate viene rifiutato. Un errore ripristina l'input precedente
del lotto; l'applicazione su piu lotti non e una transazione unica. I report di
applicazione sono in `<run>/review/apply/<id>/report.json`, con esito parziale e
codice di uscita non zero per casi irrisolti o errori. `--json` espone il report
completo, l'output normale e verbose rimane sintetico.

Dal risultato si procede direttamente con `filter_events.py --run <run>`, poi
accoppiamento, arricchimento e conteggi della pipeline semantica. Il filtro verifica
anche che le osservazioni e la policy non siano cambiate. Un normale rilancio
di `merge_integrations.py` mantiene e ricalcola il livello AI, senza perderlo.

## Contratto minimo

```json
{
  "schema": "nursind.observations.v2",
  "source": {"type": "ai", "model": "Qwen3-VL", "run_id": "estrazione-1"},
  "pages": [{
    "page_ref": "docs/card.json#p1",
    "revision": "<manifest orchestratore>",
    "source_digest": "<digest PDF verificato>",
    "status": "ok",
    "observations": [{"type": "event", "time": "07:30", "direction": null}]
  }]
}
```

Per un evento è obbligatorio soltanto `time` (`HH:MM`, compreso `24:00`).
`direction` (`E`/`U`), `day` (1–31), `date` ISO, `point` e `bbox` possono
essere omessi o null. Le coordinate sono normalizzate 0–1 nel PDF visualizzato,
origine in alto a sinistra; punto e bbox possono coesistere se coerenti.
La posizione dichiarata rimane distinta dal raffinamento OCR e non diventa
automaticamente verificata. Sono acquisibili anche osservazioni `period`
(`value: YYYY-MM`), `date` (`value: YYYY-MM-DD`) e `daily_row` (`day`).
Queste documentano la lettura; le operazioni correttive attuali riguardano gli eventi.

`source.type` è `ai` oppure `human`; l'origine dichiarata deve corrispondere
a quella del comando di ingestione. `model`, `agent` e `run_id` sono facoltativi.
Usare un run_id distinto per estrazioni indipendenti dello stesso agente.
Un retry identico è idempotente; due occorrenze identiche nella stessa estrazione
restano due letture. Letture discordanti di agenti differenti restano disponibili.

Gli stati pagina sono `ok`, `partial`, `truncated`, `error`, `skipped`.
`error` e `skipped` richiedono un elenco vuoto. Una ricevuta di inferenza viene
conservata anche senza eventi: questi stati non certificano la completezza semantica.
In testo `NONE` significa esplicitamente nessuna timbratura, mentre una risposta
vuota è un errore. Un output troncato non diventa `NONE`.

## Pacchetti e conversione senza inferenza

Il benchmark OpenAI monopagina dichiara anche `attendance`, `non_attendance`
o `uncertain` senza motivazioni testuali, salvati in `metadata.document_classification`.
Questa e una lettura documentale AI: non equivale a una revisione approvata
della classificazione pagina e non chiude lacune. Un cartellino senza eventi
resta distinto da un documento non pertinente; errori tecnici non producono
classificazioni valide. Vedere [benchmark](openai_benchmark.md).

Per una nuova lettura tramite API OpenAI, il [benchmark Colab CPU](openai_benchmark.md)
usa GPT-6.1 Terra con ora, verso e giorno, senza coordinate. Riusa gli adattatori
qui descritti e non importa osservazioni o approva correzioni automaticamente.

Il profilo locale `period-position-v1`, condiviso fra la prova di cinque pagine
e la review Batch completa v6, aggiunge il periodo YYYY-MM
di riferimento della pagina, la data completa solo se direttamente leggibile e
il bbox dell'orario in coordinate normalizzate della pagina visualizzata con
origine alto-sinistra. Attributi non leggibili restano null. Il verso proviene
da etichette, colonne o legenda, mai dall'alternanza. Il periodo e salvato come
osservazione `period`; il programma potra derivare le date separatamente.
Le coordinate dichiarate non sono automaticamente localizzazioni verificate.

Il profilo additivo `period-position-v1-category` conserva il contratto v2 e
aggiunge `metadata.document_classification.non_attendance_category`: categoria
libera sintetica in snake_case, solo per non_attendance; null negli altri casi.
Non contiene dati identificativi e non modifica o approva la classificazione.
Usare un run_id distinto; i checkpoint dei profili precedenti restano invariati.

```powershell
python src/scripts/review.py generate --run $run --lot $lot
# Lo ZIP contiene solo PDF originali a pagina singola, manifest minimo e istruzioni.
# Dopo l'estrazione, convertire il testo usando il manifest LOCALE esterno allo ZIP:
python src/scripts/review.py adapt risposta.txt --format text --context manifest.json --page <page_ref> --out risposta.observations.json --run $run --lot $lot
# Oppure convertire le pagine del benchmark già salvate:
python src/scripts/review.py adapt observations.json --format notebook --context manifest.json --out risposta.observations.json --run $run --lot $lot
```

Il testo accetta `HHMM E/U/? DAY X Y` oppure quattro coordinate bbox,
in scala 0–1000; `-` indica un campo ignoto. Anche il solo orario è conservato.
Coordinate malformate lasciano la lettura senza posizione e producono un
diagnostico `partial`. L'adattatore notebook supporta `day_observed`,
`point_pdf_norm`, `bbox_pdf_norm`, stato e metadati del benchmark originale.
Conserva i valori originali e i raffinamenti OCR separatamente. Non esegue modelli.
Contesto discordante o associazione pagina/manifest non univoca sono bloccanti.

Salvare il JSON convertito accanto allo ZIP con il nome `response` indicato
dal manifest locale, poi usare `collect --validate-only` e `collect`.
I report contengono `accepted.json`, `rejected.json`, `skipped.json` e `report.json`.
Per prove dirette dell'operatore sono disponibili `validate`/`ingest` sul JSON.
L'ingestione è parziale per impostazione predefinita, atomica con `--strict`.
Le ricevute pagina sono incluse nei contatori, oltre alle osservazioni.

`generate --legacy-csv` conserva i pacchetti contestuali precedenti e la loro
validazione ancorata. I batch già pubblicati e lo storico accettato restano validi.

## Riconciliazione e approvazione

Il confronto è locale alla pagina e uno a uno per estrazione. Produce `MATCHED`,
`MISSING`, `DIFFERENT`, `AMBIGUOUS`, `UNRESOLVED` oppure `STALE`.
Orario e verso da soli non identificano un evento tra giorni diversi.
Il mancato riscontro non genera mai una cancellazione. Un cambio OCR può
rendere obsoleta l'associazione senza invalidare una lettura dello stesso PDF.
Un giorno osservato può ricevere una data derivata soltanto da un periodo univoco
e valido; il metodo e le evidenze rimangono nella provenienza.

Il Revision Engine applica soltanto revisioni interne approvate:
`CREATE`, `UPDATE`, `DELETE` (esclusione logica) e `REVOKE`.
Le revisioni sono aggiunte a `integration/history.json`; il parser è immutabile.
Ogni attributo conserva autore/origine, valore precedente, revisione e osservazioni
di supporto. La priorità è manuale > AI > parser. Valori mancanti restano ignoti.
Gli eventi incompleti sono visibili ma esclusi dall'abbinamento e dal conteggio.

```powershell
python src/scripts/review.py revise revisione.json --run $run --lot $lot
# Solo per approvare esplicitamente una proposta corroborata dalle osservazioni:
python src/scripts/review.py revise revisione.json --origin ai_integration --run $run --lot $lot
```

La richiesta contiene `page_ref`, `revision`, `source_digest`, `expected_history`,
`action`, `reason`, eventuali `changes`, `observation_ids` e `depends_on`.
UPDATE/DELETE richiedono `target_id` e `expected_entity` (hash proiettato
dall'Inspector). REVOKE richiede `revokes` con l'ID della revisione.
CREATE richiede almeno `changes.time`. Gli hash impediscono di approvare su
uno storico o un'entità modificati nel frattempo. Le pagine chiuse devono essere
riaperte prima di cambiare entità; possono comunque ricevere letture documentali.
L'esclusione richiede una decisione manuale, mai l'assenza di una lettura AI.

Prima di scrivere lo storico viene simulato il merge completo: conflitti,
dipendenze e collisioni cronologiche tra pagine bloccano la revisione.
Il comando e le API di salvataggio registrano la decisione senza pubblicare
una generazione: `published: false`, `merge_required: true`, codice CLI 0
quando il salvataggio riesce. Questo stato indica lavoro salvato da applicare.
L'Inspector mostra un'anteprima locale della pagina, distinta dagli Effective
Documents pubblicati. Si possono salvare pi? decisioni e revoche prima di
aggiornare il lotto.

La pubblicazione avviene soltanto con **Aggiorna risultati del lotto**
(`POST /api/merge`) oppure con `merge_integrations.py --run ... --lot ...`.
Questa azione applica insieme tutte le modifiche salvate e verifica l'integrit?
globale. Un errore non elimina le decisioni gi? registrate. L'anteprima non
alimenta conteggi o consegne. Le revisioni di entit? mantengono il preflight
globale al salvataggio: pu? ancora richiedere tempo, ma non riscrive il lotto.

Dopo l'aggiornamento eseguire merge e filter prima dei conteggi. L'algoritmo
di merge è versione 6; le generazioni precedenti richiedono un nuovo merge,
senza nuova inferenza o OCR. L'identificazione dei dipendenti mantiene il criterio
esistente: BUG-08 richiede ancora verifica degli identificativi documentali.

## Verifica su risultati reali

Il 12 dicembre 2026 la conversione e la validazione in sola lettura hanno acquisito
tutte le 70 osservazioni di 3 pagine GPU e le 17 di una pagina CPU GGUF.
I quattro contesti correnti sono stati verificati con manifest e PDF digest locali.
I contatori sono 73 e 18 ACCEPTED includendo le ricevute pagina. Non sono state
importate nello storico operativo né eseguite nuove inferenze. Questa verifica
dimostra compatibilità del formato, non accuratezza della lettura del PDF.

Fonti fornite dall'utente:

- [Risultati GPU](https://drive.google.com/file/d/1yadKxXkCMySBgBk1h86g3WJN8iWI6PFZ/view).
- [Risultati CPU GGUF](https://drive.google.com/file/d/1G0nsndVfoPQrAHqqU_t7T-mZVWfST8-4/view).
- [Notebook originale](https://colab.research.google.com/drive/17MqRahZ1U8sSdYkO8ympiZjrwXi5ZV8b).

I test sintetici in `tests/test_observations_v2.py` coprono inoltre ingestione
parziale/strict, idempotenza, approvazione, provenienza, revoca, precedenza manuale,
collisioni tra pagine, compatibilità CSV, API e CLI normale/verbose/JSON.
La verifica visiva dell'Inspector è rimandata all'utente.

Verifica tecnica: 163 scenari distinti coperti dalla suite estesa e dai rilanci
mirati. La suite estesa ha dato 158 successi e quattro errori nelle nuove
asserzioni sul campo opzionale `observations`; corrette quelle asserzioni,
il rilancio finale di 36 test (osservazioni v1/v2 e batch distribuiti) è passato.
Ruff e `git diff --check` sono passati. La build dell'Inspector è riuscita con
`npm run build -- --configLoader native`. Non è stata eseguita l'intera suite
del repository né un nuovo conteggio operativo. Nessun commit creato.
