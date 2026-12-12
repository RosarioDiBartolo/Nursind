# Benchmark OpenAI (CPU)

## Dal notebook agli eventi effettivi

Il percorso diretto e `review.py apply observations.json --package <ZIP>
--run <run>`: pubblica gli Effective Documents a partire da parser, integrazioni
gia accettate e osservazioni AI. `--out-run <run-separata>` esegue una prova
isolata; non effettua chiamate API. Il comando non passa da collect o CSV di
proposte. Per le regole di unione, provenienza e controlli, vedere
[agent_observations.md](agent_observations.md#percorso-diretto-parser--osservazioni--effective-documents).
Da effective si prosegue con `filter_events.py --run <run>` e i passi semantici
di accoppiamento/conteggio. Il semplice `receive` continua a salvare soltanto
letture documentali nello storico, senza applicarle agli eventi.

## Prova di cinque pagine: periodo, date osservate e posizione

Il notebook locale include in fondo la cella **TEST NUOVO CONTRATTO — SOLO 5
PAGINE**. Eseguire setup, inventario e controllo accesso; saltare preparazione
e invio del batch completo, quindi eseguire soltanto la nuova cella. Non usare
Esegui tutto per questa prova. Il test usa cinque richieste Standard, senza
sconto Batch, per ottenere subito un riscontro; non avvia il batch completo.

La selezione locale usa cinque pagine con eventi nei risultati precedenti v5,
preferendo lotti diversi. Il modello non vede quelle letture, ma solo il PDF.
Output separato: `runs/openai-benchmark-local/openai-gpt61terra-five-pages-period-position-v1/`.
Stesso RUN_ID: riuso dei checkpoint, nessun reinvio automatico dopo errore.

Profilo `period-position-v1`: il modello restituisce `page_type`, `period`
YYYY-MM/null e gli eventi con `type`, `time`, `direction`, `day`, `date`, `bbox`.
Il periodo deve essere quello di riferimento, non la data di stampa. `date`
e direttamente leggibile, non costruita dal modello combinando periodo e giorno.
Verso da E/U, parole, intestazioni di colonna o legenda esplicita, mai da orario
o alternanza. Il bbox racchiude i caratteri dell'orario, con coordinate 0..1
sulla pagina visualizzata, origine alto-sinistra. Posizioni non leggibili: null.

Il programma conserva il periodo come osservazione pubblica `type=period`,
`value=YYYY-MM`; gli eventi restano nel contratto pubblico v2 gia supportato.
Non completa date o versi, non raffina o certifica le coordinate e non approva
revisioni. Le risposte originali e i consumi sono nei checkpoint/report. Le run
v5 gia esistenti conservano il loro contratto; la review completa aggiornata usa
ora il medesimo profilo del pilot con RUN_ID distinto v6.

## Notebook locale: vera Batch API

`notebooks/Nursind_OpenAI_Benchmark_Local.ipynb` usa ora la Batch API OpenAI
con `gpt-6.1-terra`: upload con purpose `batch`, endpoint `/v1/responses`,
finestra `24h`. Il prezzo Batch e il 50% di quello Standard per input e output;
lo ZIP da solo non comporta alcuno sconto. Ogni richiesta contiene una sola pagina
e usa lo stesso prompt e schema `period-position-v1` della prova di cinque pagine.
Il profilo e salvato nelle impostazioni del piano e dichiarato nel report;
il recupero decodifica le risposte secondo quel profilo, anche dopo un riavvio.
Le vecchie run senza profilo esplicito mantengono il contratto minimo originale.

RUN_ID predefinito: `openai-gpt61terra-local-batch-period-position-v6`.
Non riutilizzare la cartella v5 per questa configurazione. Il cambio di contratto
richiede nuove letture a pagamento delle pagine: non ricostruisce periodo o bbox
dalle risposte vecchie. Le nuove letture restano separate, senza importazione,
approvazione, merge o conteggio automatici.

La configurazione predefinita legge direttamente `runs/review-blocco-2.zip`,
prepara job fino a 100 pagine e mantiene al massimo 4 job in corso. I job sono
ulteriormente divisi se il JSONL supera 180 MB. Ridurre la concorrenza se il
progetto ha una quota di token accodati inferiore. Le 24 ore valgono per ogni
job accettato, non per l'intero blocco elaborato a ondate.

La cella di inventario e quella di preparazione sono locali. Solo la cella
**INVIA E MONITORA BATCH API** crea job a pagamento. Non usa `responses.create`.
I job gia inviati continuano anche a PC spento; gli altri attendono la ripresa
del notebook. Mantenere lo stesso RUN_ID e `batch-state.json`: file ID e Batch ID
evitano reinvii. Un esito incerto viene cercato nei metadata remoti e, se non
risolto, blocca gli invii invece di rischiare una seconda fatturazione.

Il coordinatore associa i risultati tramite custom_id, indipendentemente
dall'ordine restituito. Durante il lavoro scrive `observations.partial.json`;
al termine pubblica `observations.json` e `report.json`. Scadenze ed errori
restano distinti dalle pagine senza timbrature. Nessuna correzione e approvata.
I JSONL di richiesta sono rimossi dopo la conferma del Batch ID; restano i
risultati e i checkpoint necessari. Non eliminare lo ZIP sorgente.

Rigenerazione locale: `python src/scripts/tools/build_openai_benchmark_notebook.py --local`.
Test offline: `pytest tests/test_openai_batch.py tests/test_openai_benchmark.py`.
Il vecchio notebook Colab descritto sotto usa il percorso sincrono Standard.

## Percorso semplice: prepara, carica, acquisisci

Dal computer, un unico ZIP per il blocco (include anche i lotti annidati):

```powershell
.venv\Scripts\python.exe src\scripts\review.py prepare --run "runs/Blocco 2-input" --out "runs/review-blocco-2.zip"
```

Per impostazione predefinita seleziona le pagine segnalate dal parser, comprese
quelle non riconosciute; non presume che siano tutte cartellini. `--all-pages`
include anche le pagine chiuse dal parser; `--lot` restringe il lotto e
`--limit 5` prepara un pilot. Le integrazioni precedenti non vengono cancellate.
Lo ZIP esistente non viene sovrascritto: scegliere un nuovo nome se necessario.

Nel [notebook Colab](https://colab.research.google.com/drive/1TIAG3X5Z-WGrWY98ATlUkRn2jO_5jShO)
lasciare `INPUT_MODE='upload'`: nella cella **Caricare un solo ZIP** selezionare
`review-blocco-2.zip`. Non occorrono manifest esterni, CSV di riferimento o
spostamenti fra cartelle di batch. `MAX_PAGES=None` legge tutte le pagine uniche
del pacchetto; impostarlo a 5 per un pilot. L'output viene anche salvato su Drive
e il notebook offre automaticamente il download di `observations.json`.

Sul computer, acquisire il solo file restituito usando lo stesso ZIP locale:

```powershell
.venv\Scripts\python.exe src\scripts\review.py receive "C:\percorso\observations.json" --package "runs/review-blocco-2.zip" --run "runs/Blocco 2-input"
```

`receive` riconosce i lotti dal pacchetto, verifica identita e perimetro e usa il
servizio canonico di ingestione delle osservazioni. `--validate-only` controlla
senza acquisire. Report dettagliati: `<run>/review/imports/<id>/report.json` e
relative sottocartelle per lotto. Non approva correzioni, non riclassifica le
pagine del parser e non avvia il merge. Errori o risposte mancanti producono
esito parziale e codice di uscita non zero. L'acquisizione e atomica per lotto,
non per l'intero blocco: gli esiti gia persistiti restano tracciati e una
ripetizione identica e idempotente.

Prima dell'acquisizione, `receive` completa i soli versi mancanti delle pagine
`ok`, nell'ordine degli eventi fornito dal modello, senza ordinare per ora o
azzerare al cambio giorno. La prima direzione nota determina l'alternanza anche
all'indietro; ogni successiva direzione nota resta invariata e determina il
verso atteso successivo. Senza direzioni note la pagina inizia da E. Ogni pagina
riparte indipendentemente. Osservazioni non evento non incidono sull'alternanza;
pagine parziali, troncate o fallite non vengono completate.

Il JSON sorgente resta invariato. Le copie per lotto e la ricevuta pagina nello
storico conservano `metadata.direction_inference`, con policy
`page-alternation-v1`, indice originale dell'osservazione (da 1), verso dedotto,
valore originale nullo e indice dell'evento di riferimento (nullo nel fallback).
Il report e l'esito CLI riportano il numero di versi dedotti sulle pagine uniche.
Questa e una deduzione euristica, non una lettura del modello o un'approvazione:
timbrature mancanti possono interrompere l'alternanza. Non ricostruisce date,
non modifica direzioni note e non avvia merge o conteggi.

### Duplicati

Una pagina e identificata da SHA-256 del PDF originale e numero pagina. Copie
della stessa pagina sono inviate una sola volta e tutte le assegnazioni ai
lotti sono conservate, per distribuire la lettura al ritorno. Il contenuto
esportato viene confrontato senza ID/metadata tecnici del PDF; una differenza
reale del contenuto blocca la preparazione. Pagine di sorgenti diverse non sono
fuse solo per somiglianza o nome file. Timbrature ripetute non sono deduplicate.

Revisioni discordanti per la stessa pagina, pacchetti incoerenti e risposte
duplicate incompatibili vengono rifiutati. Risposte identiche ripetute sono
ignorate; checkpoint di inferenza gia completi vengono riusati anche quando
cambiano soltanto le assegnazioni ai lotti. I PDF sono scritti/letti a flusso,
senza caricare l'intero blocco in RAM.

I vecchi pacchetti rimangono utilizzabili con `INPUT_MODE='drive_folder'`.
La modalita semplice usa il RUN_ID `openai-gpt61terra-simple-minimal-v4`
(locale Batch: `openai-gpt61terra-local-batch-period-position-v6`). Nessun pacchetto operativo
o inferenza viene creato automaticamente dall'aggiornamento del notebook.

## Lettura singola e tipo di pagina

La versione corrente legge ogni pagina separatamente una sola volta, senza
contesto adiacente o seconda passata. Il modello restituisce soltanto `page_type`
e `observations`, senza motivazioni o commenti testuali:

- `attendance`: cartellino/registro o prospetto giornaliero presenze/assenze,
  anche quando la pagina non contiene timbrature;
- `non_attendance`: documento di altro tipo, con `observations: []`;
- `uncertain`: illeggibilita o dubbio sul tipo, senza forzare la classificazione.

```json
{"page_type":"non_attendance","observations":[]}
```

Totali orari e durate non sono timbrature; assenza di eventi non prova da sola
che una pagina sia estranea. Un documento misto con timbrature effettive e
classificato `attendance`. Le timbrature mantengono solo ora/verso/giorno,
senza coordinate; valori non visibili restano null.

L'involucro pubblico resta `nursind.observations.v2`: la classificazione dichiarata
dal modello e conservata in `metadata.document_classification`, distinta dallo
stato tecnico. Un errore/troncamento non produce una classificazione valida.
I conteggi dei tipi sono in `report.json.page_types`. Il risultato non modifica
la classificazione canonica del parser e non approva revisioni.

Il RUN_ID corrente e `openai-gpt61terra-simple-minimal-v4`; quello locale
e `openai-gpt61terra-local-simple-minimal-v4`. Nuovi prompt/schema usano
checkpoint distinti e non sovrascrivono i benchmark precedenti. Nessuna nuova
inferenza eseguita per questa modifica. Verifica del flusso semplice e dei batch
precedenti: 56 test passati (inclusi CLI normale, verbose e JSON).

**Blocco verificato il 12 dicembre 2026:** `gpt-5-mini` e il suo snapshot
`gpt-5-mini-2025-08-07` hanno `shutdown_date: 2026-12-11`. OpenAI ne documenta
il ritiro nella [pagina deprecazioni](https://developers.openai.com/api/docs/deprecations),
indicando `gpt-6.1-terra` come sostituto. Il GET dei metadati continua a riuscire,
mentre l'inferenza restituisce 404 `model_not_found`. Il controllo ora rifiuta
modelli ritirati anche se i loro metadati sono consultabili.

Il notebook locale e ora migrato a **`gpt-6.1-terra`**. La richiesta mantiene
Responses API, `store=False`, `text.format` con JSON Schema strict e PDF inline
`input_file`/`file_data`. Usa **`reasoning.effort: low`** (Terra non supporta
`minimal`) e **`detail: high`** per il PDF. Il limite predefinito resta 8000
token di output. Gli eventi del modello contengono soltanto ora, verso e giorno;
il contratto `nursind.observations.v2` viene aggiunto dal sistema come prima.

Fonti verificate il 12 dicembre 2026:
[modello Terra](https://developers.openai.com/api/docs/models/gpt-6.1-terra),
[input PDF](https://developers.openai.com/api/docs/guides/pdf-files).
Le modalita di effort ammesse sono `none`, `low`, `medium`, `high`, `xhigh`,
`max`; effort e dettaglio PDF entrano nell'identita del checkpoint. Il nuovo
RUN_ID della prima migrazione era `openai-gpt61terra-local-time-direction-day-v1`: i tentativi precedenti
con GPT-5 mini restano nella propria cartella e non vengono riusati.

Verifica reale della migrazione: una sola richiesta con PDF sintetico monopagina,
due timbrature attese e nessun dato personale. L'API ha accettato i parametri e
restituito entrambe le tuple ora/verso/giorno corrette. Consumi: 259 token input,
51 output. Artefatti sotto `runs/openai-benchmark-local/synthetic-terra-migration-v1/`.
Nessun batch operativo eseguito. Questa prova verifica l'integrazione API, non
l'accuratezza sui cartellini reali. I 26 test offline del benchmark sono passati.

## Esecuzione locale (Jupyter / VS Code)

Aprire `notebooks/Nursind_OpenAI_Benchmark_Local.ipynb` e scegliere il kernel
Python `.venv` di Nursind. Non servono Colab, mount Drive o GPU. Il notebook
importa i moduli correnti da `src/core`, senza incorporarne copie.

```powershell
.venv\Scripts\python.exe -m pip install "openai>=2,<3" ipykernel
```

Eseguire le celle in ordine. La chiave viene letta da `OPENAI_API_KEY`, dal
`.env` del progetto oppure richiesta con inserimento nascosto. Il controllo
del modello precede l'inferenza e controlla anche la data di ritiro. Riavviare
il kernel dopo la migrazione per evitare vecchi moduli Python ancora in memoria.

Il notebook locale legge direttamente `PACKAGE_PATH`, preimpostato su
`runs/review-blocco-2.zip`. Non richiede upload, download, Drive o CSV precedenti.
`MAX_PAGES=None` seleziona tutte le pagine uniche; impostare 5 per un pilot.
L'inventario iniziale verifica hash e duplicati, mostrando avanzamento per pagina.
Solo la successiva cella di inferenza invia singole pagine a OpenAI.

Risultati e checkpoint locali: `runs/openai-benchmark-local/<RUN_ID>/`.
I checkpoint Colab non sono copiati automaticamente. Nessun input operativo
viene modificato; il notebook non importa letture o approva correzioni.
L'API richiede comunque Internet. Per rigenerare la variante locale:

```powershell
.venv\Scripts\python.exe src\scripts\tools\build_openai_benchmark_notebook.py --local
```

## Esecuzione Colab

Aprire `notebooks/Nursind_OpenAI_Benchmark_CPU.ipynb` in Colab con runtime
Python 3 senza acceleratore. Il notebook incorpora una copia dei moduli core
necessari; non richiede repository remoto, GPU, OCR o modello locale.

Le cartelle Drive configurate sono quelle indicate dall'operatore:

- batch ZIP: `1yY3EkVqm_qLzO9ptnfzcI5t5F7Ai3mVW`;
- revisioni CSV precedenti: `17sLnA1sM3xfYoryc55FcpLzPim_Yu23S`;
- destinazione notebook e output: `13bIdwpPblxneBpZWVmTdmvbjrk6ix9Hr`.

Gli input vengono letti tramite Drive API dopo autenticazione Colab. Il percorso
di output nel mount viene risolto dall'ID, senza assumere il nome della cartella.
Le cartelle di input non vengono modificate. I risultati restano sotto
`openai_benchmark/<RUN_ID>/` nella destinazione. Una GPU eventualmente scelta
manualmente sarebbe inutilizzata: selezionare CPU per non consumare quella quota.

## Esecuzione

1. Aggiungere `OPENAI_API_KEY` ai Secrets Colab e consentire l'accesso al notebook,
   oppure inserire la chiave nel prompt nascosto. Non salvarla nelle celle.
2. Eseguire installazione, autenticazione, bootstrap e inventario.
3. Lasciare il pilot di 5 pagine del batch 1, oppure configurare `BATCH_NAMES`
   (`[]` seleziona tutti i batch) e `MAX_PAGES` (`None` non impone un limite).
4. Eseguire la cella di inferenza, poi il confronto. Le API hanno fatturazione
   separata da ChatGPT; `MAX_OUTPUT_TOKENS` limita l'output per richiesta, non
   rappresenta un tetto monetario complessivo.

Il modello riceve solo il PDF monopagina originale e le istruzioni: eventi
con `time` obbligatorio, `direction` e `day` nullable. Structured Outputs richiede
le chiavi nullable esplicite; nessuna coordinata, data completa, identita,
proposta correttiva, CSV precedente o contesto del parser viene inviato.
Il programma aggiunge l'involucro `nursind.observations.v2` usando `adapt_page`.

Lo SHA-256 del documento originale viene dal manifest ufficiale. Il benchmark
registra separatamente lo SHA-256 del PDF monopagina esportato: non confronta
questi due hash e non pretende di riverificare il documento multipagina assente.
Servono ZIP ufficiali con manifest completo; i pacchetti minimi esterni senza
identita/revisione/digest richiedono anche il manifest locale dell'orchestratore.

## Ripresa e stati tecnici

Prima dell'inferenza, la cella di controllo usa `GET /models/gpt-6.1-terra`
sull'endpoint ufficiale `https://api.openai.com/v1`: non invia PDF e non avvia
generazioni. HTTP e codice macchina vengono mostrati senza stampare chiavi o
messaggi potenzialmente sensibili. Un 404 non distingue da solo modello assente
e accesso negato al progetto/chiave: serve il codice diagnostico del provider.
Il controllo dei metadati non garantisce il successo della successiva inferenza.
Errori HTTP 400/401/403/404/429 fermano l'invio delle pagine successive;
il report le conta come pending/skipped, senza dichiararle lette.

Per una prova precedente con soli `error_type: NotFoundError`, il dettaglio
originario non e recuperabile dai checkpoint: eseguire la cella di controllo.
Solo dopo la risoluzione e un controllo riuscito, impostare `RETRY_FAILED=True`
per ripetere esplicitamente le pagine fallite, mantenendo lo stesso RUN_ID.

Usare lo stesso `RUN_ID` per riprendere la stessa prova; configurazioni diverse
nella stessa cartella vengono rifiutate. I checkpoint includono configurazione,
identita pagina e hash del PDF esportato. Non lanciare due istanze concorrenti
con lo stesso RUN_ID.

Una risposta completa valida con elenco vuoto e `ok` rappresenta una lettura
senza timbrature. Rifiuti, risposte malformate, errori tecnici e troncamenti
producono stati distinti e non attestano una pagina vuota. Le risposte originali
sono salvate prima dell'adattamento, con tentativi separati.

Le risposte complete vengono riusate. Per impostazione predefinita anche gli
errori e le richieste interrotte restano senza reinvio automatico; impostare
`RETRY_FAILED=True` per ripeterle consapevolmente. Un timeout puo corrispondere
a una richiesta gia fatturata. SDK con `max_retries=0`, timeout 180 secondi.
Il progresso INFO include attese API e heartbeat ogni 15 secondi.

## Output e confronto

- `observations.json`: letture nel contratto pubblico v2;
- `report.json`: esito tecnico, conteggi, consumi restituiti dall'API e ID risposte;
- `pages/<checkpoint>/`: richiesta senza chiave/base64, tentativi, risposta e letture;
- `comparison.json`: accordo con i CSV precedenti su ora/verso/giorno, solo per
  pagina e revisione corrispondenti e letture complete.

I CSV preesistenti sono integrazioni AI potenzialmente parziali, non un gold
standard certificato: il confronto non pubblica precision/recall assolute.
Eventi aggiuntivi osservati non sono automaticamente falsi positivi. I consumi
nel report riguardano le risposte selezionate; per tutti i tentativi consultare
i file `attempt-*.json` e la fatturazione OpenAI.

Il notebook non importa integrazioni, non aggiorna entita, non approva revisioni
e non avvia conteggi. Per gli ZIP CSV legacy, usare sul computer il percorso
operatore `review.py validate` / `ingest` sulle osservazioni, specificando run e
lotto correnti. Non sostituire i CSV attesi dai vecchi batch con JSON. Dopo
l'acquisizione, il confronto e le approvazioni restano nel Revision Engine.

## Manutenzione e verifica

Discovery eseguita sotto `src` e `docs`; riusati adattatori, validazione degli
eventi, fingerprint, scritture atomiche, logging e progresso canonici. La logica
condivisa rimane sotto `src/core/integration/benchmark_*.py` e
`openai_benchmark.py`; il notebook fa bootstrap e orchestrazione.

Rigenerare il notebook dopo una modifica ai moduli incorporati:

```powershell
.venv\Scripts\python.exe src\scripts\tools\build_openai_benchmark_notebook.py
.venv\Scripts\python.exe -m pytest tests/test_openai_benchmark.py tests/test_observations_v2.py
```

I test offline verificano stati, ripresa, attesa lenta, errori parziali e formato.
Non dimostrano l'esito di una chiamata reale, l'accesso Colab al Drive o la
precisione del modello sui cartellini. Nessuna inferenza viene eseguita dal builder.
