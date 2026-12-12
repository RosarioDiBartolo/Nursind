# Benchmark OpenAI in Colab (CPU)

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

Prima dell'inferenza, la cella di controllo usa `GET /models/gpt-5-mini`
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
