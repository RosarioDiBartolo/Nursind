# Campagna Medium privata

Il coordinatore esegue un lotto alla volta di 2–32 pagine fisiche originali e integre. Mantiene separati i due ingressi GPU, le ricevute diagnostiche, il confronto e i conteggi operativi. Nessuna riscrittura del Workspace e nessun automatismo di adozione. Una pagina senza testo riconosciuto è un esito distinto e non dimostra l'assenza di eventi.

## Preparare la sessione

Dalla radice del progetto, su Windows con i dati operativi già disponibili e il produttore approvato, verificare lo stato prima di preparare altro lavoro.

```powershell
$env:PYTHONDONTWRITEBYTECODE = '1'
$env:PYTHONPATH = 'src'
.venv\Scripts\python.exe -B src\scripts\medium_campaign.py status --json
```

La .venv coordina le letture locali. Il processo figlio usa il client ufficiale kagglesdk già configurato nel Python di sistema. Se necessario, indicare il suo eseguibile con `--sdk-python`. Il profilo deve appartenere al titolare atteso. Nessun token sulla riga di comando, nel registro o nel rapporto. Il processo che rilegge le ricevute usa la stessa .venv del coordinatore.

L'accesso deve avere una scadenza esplicita con fuso orario. Prima di ogni intento il preflight richiede più di 660 secondi residui per coprire due processi da 300 secondi e un margine di 60. Il processo che invia la richiesta e quelli che leggono il servizio richiedono ciascuno più di 360 secondi all'avvio. Anche dopo un preflight riuscito una revoca o un ritardo possono impedire l'operazione.

Solo con autorizzazione esplicita, aggiungere `--renew-session` a `upload`, `launch` o `resume` per consentire al singolo processo SDK di ottenere un accesso temporaneo dello stesso profilo quando il margine è insufficiente. Il client richiede al massimo una volta per processo un accesso di 15 minuti e verifica la durata residua della risposta. Non salva il profilo e non passa credenziali tra processi. Un'attesa lunga può richiedere più accessi temporanei distinti nei successivi processi di lettura. Senza questa opzione il margine insufficiente ferma il processo con `credentials_expiring`. La mancanza di titolare, scadenza o accesso iniziale resta bloccante anche con l'opzione.

L'unico operatore autorizzato conferma il lotto col coordinatore. Prima di ogni azione remota verifica nell'interfaccia del servizio che il notebook sia privato con solo il titolare in Share, senza Active Events. Controlla la persistenza e l'esposizione delle versioni private, la sola origine prevista, i costi e le autorizzazioni applicabili. Il client verifica titolare e collaboratori del dataset, identità, versione, sorgenti e configurazione del notebook, stato e quota GPU. Non può certificare l'elenco completo di condivisione del notebook e gli altri eventi attivi. I due riscontri manuali restano distinti.

## Coda e preflight in memoria

La coda approvata è una sequenza ordinata e senza duplicati di chiavi SHA256-pagina decimale senza zeri iniziali. Il sigillo è SHA-256 della sequenza UTF-8 separata da LF senza terminatore. `operator.next_batch` consuma i prefissi con ritiro, confronto e pulizia verificati. Esclude definitivamente anche le chiavi poste in quarantena esplicita, senza attribuire loro alcun recupero. Riprende i numeri di versione e le prove dall'ultimo rilascio verificato. Seleziona fino a 32 chiavi e ne lascia due se l'ultima rimarrebbe sola. Le due corsie richiedono almeno una pagina ciascuna. In caso di limite di dimensione ridurre `limit` prima di qualsiasi transito. Non saltare una sospesa per proseguire tacitamente.

Il punto d'ingresso dal processo privato dell'operatore è il seguente.

```python
from pathlib import Path
from core.drive.logging_utils import setup_logging
from core.workspace.medium_campaign import cli, ledger, operator, program

setup_logging(False)
history = ledger.load(Path("runs/diagnostics/PATR-13/campagna.json"))
settings, keys = operator.next_batch(history, approved, checksum, first)
if keys:
    selection = dict(attested_selection, keys=keys)
    make_code = program.from_previous(
        settings, worker_bytes, entry_bytes, entry_sha=prior_entry_digest
    )
    packet, summary = operator.preview(
        settings=settings, selection=selection, make_code=make_code
    )
```

- `first` descrive il primo lotto gestito da questo registro. Include `number`, `owner`, `dataset`, `dataset_version`, `kernel`, `kernel_id`, `kernel_version`, `producer`, `previous_files`, `previous_cell` e `previous_bundle`. Le versioni indicano la destinazione successiva a quella già verificata. I file precedenti sono indicizzati per nome e legati a `size` e `sha256`. Il risultato precedente comprende anche `name`.
- `attested_selection` riguarda la coda qualificata nella revisione dichiarata da `revision`. Comprende i due riscontri positivi `holds_checked` e `prior_runs_checked`, le liste `pending`, `reserved` e `reusable` e le impronte `held_rgb` e `held_models`. L'operatore fornisce anche gli impedimenti storici esterni agli indici vivi, comprese copie sospette o letture precedenti riutilizzabili. Un'attestazione non sostituisce le verifiche di idoneità, storia e accesso.
- L'operatore recupera in RAM il worker e il notebook dell'ultima versione verificata, dai transiti ancora presenti o dal servizio privato. Verifica gli input precedenti e l'impronta integrale del notebook serializzato in JSON UTF-8 con chiavi ordinate, separatori compatti e caratteri Unicode originali. Dopo il primo ritiro il valore atteso è `operator.latest_release(history)["plan"]["entry"]`. Il programma genera i nuovi sorgenti modificando solo nome del worker, marcatori di versione, cardinalità, membri e impronte. Verifica le assegnazioni letterali e le due celle. Non esegue il codice GPU localmente. Prima di confermare, simulare localmente i due ingressi e un errore, verificare i sigilli e la corrispondenza al produttore autorizzato.
- La preparazione rilegge il Workspace in sola lettura su base stabile, rifiuta WAL pendente, alias, decisioni manuali, blind, storie irrisolte, archiviate, riserve, impronte già viste, riusi e sospesi. Un layout diverso dall'estrazione richiede il replay esatto dell'overlay approvato. Nessuna deroga geometrica. Il rendering avviene solo dopo questi controlli. Confrontare `summary` con il lotto approvato, senza stampare `packet` né i dati di pagina.

## Tre fasi e due intenti

Dopo conferma locale, `cli.main(["prepare", "--json"], packet=packet)` prepara i cinque transiti verificati. In alternativa `prepare` accetta il solo pacchetto JSON UTF-8 da stdin senza file supplementari. Il primo esito contiene l'impronta `intent` da vincolare al caricamento. Il registro privato unico `runs/diagnostics/PATR-13/campagna.json` è sostituito atomicamente sotto il lock di servizio `campagna.lock`. Il secondo intento è disponibile soltanto dopo avere verificato la nuova versione privata rileggendo ogni byte degli ingressi.

Con i riscontri effettivi per la **prima** transizione e l'impronta corrente in `$intentUpload`, eseguire una volta.

```powershell
.venv\Scripts\python.exe -B src\scripts\medium_campaign.py upload --intent $intentUpload --owner-only --no-active-events --persistence-checked --wait 180 --json
```

Verificare il risultato, ripetere i controlli di accesso per la **seconda** transizione e usare il nuovo intento in `$intentLaunch`.

```powershell
.venv\Scripts\python.exe -B src\scripts\medium_campaign.py launch --intent $intentLaunch --owner-only --no-active-events --persistence-checked --wait 1200 --json
```

Ogni azione ripete i controlli locali e remoti e salva e rilegge il proprio tentativo prima della mutazione. Il registro memorizza l'impronta della facoltà monouso. La facoltà stessa rimane in memoria. Partono solo i due archivi .bin e il worker verificato, poi la sola entry del notebook privato. La mappa dei riferimenti resta locale. Il tetto sui transiti è 65.000.000 byte complessivi, con 2.000.000 riservati all'uscita in preflight. Una dimensione eccedente blocca la scrittura.

## Riprendere

```powershell
.venv\Scripts\python.exe -B src\scripts\medium_campaign.py resume --wait 900 --json
```

`resume` legge soltanto lo stato, gli ingressi e gli esiti della campagna sul servizio. L'eventuale autorizzazione separata al rinnovo in memoria riguarda il solo accesso SDK. La ripresa avanza localmente dopo prove positive. Se un tentativo non si vede ancora sul servizio, resta sospeso. Non ritrasmettere il lotto e non ricostruire il registro per forzarlo. Se un errore di configurazione o un conflitto impedisce di attribuire una versione, segnalare l'ultimo stadio, conservare i transiti e riconciliare il servizio. In caso di interruzione locale prima di `prepared` ripetere la sola preparazione identica dopo aver controllato i transiti. I file discordanti restano sul posto.

Per un errore remoto i codici `reserve_blob_N`, `put_blob_N`, `register_dataset` e `register_notebook` distinguono prenotazione, trasferimento, registrazione del dataset e registrazione del notebook. Il suffisso indica il codice HTTP se disponibile. Nessun errore riabilita un intento consumato. In `upload_attempted` l'assenza della nuova versione lascia `upload_unresolved`, anche se il profilo ha recuperato l'accesso. Il passaggio a `uploaded` richiede la versione pronta, gli ingressi delle due versioni verificati al byte e la conferma dello stato remoto.

Il ritiro richiede arresto, GPU libera, log, versione, impronte e inventari completi. Il coordinatore conserva lo ZIP verificato prima di normalizzare il contenuto. Verifica checkpoint, CRC, due archivi, produttore, geometrie e integrità delle singole risposte. Ricontrolla le protezioni prima di archiviare sotto `runs/diagnostics/ocr-v6-medium-20261228/pages/`. Riutilizza solo ricevute preesistenti byte identiche in ripresa. Dopo una seconda lettura in un altro processo esegue il confronto complementare e ricontrolla il pubblicato. Solo a quel punto rimuove i sei transiti autenticati da `PATR-13/temporanei/`. Un impedimento al ritiro o al confronto resta registrato come stadio incompleto. Nessun acquisto, invio sostitutivo, correzione di eventi o eliminazione di versioni private.

L'uscita standard predefinita e con `--verbose` è sintetica. `--json` restituisce fase, intento applicabile, stato di attesa, metriche aggregate delle ricevute e confronto. I progressi INFO vanno su stderr. Il codice 0 indica esito regolare dello stadio, 2 attesa, 3 esito parziale con pagine sospese, 1 arresto e 130 annullamento. Solo `completed=true` e `stage=cleaned` attestano la conclusione integrale del lotto.

## Quarantena di un trasferimento fallito prima dell'avvio

Se un caricamento si arresta in `upload_attempted`, riconciliare prima il servizio con `resume`. Quando la nuova versione è disponibile e corrisponde agli ingressi si procede con la seconda autorizzazione. Un semplice ritardo, un errore senza causa identificabile o un tentativo di avvio del notebook escludono la procedura di quarantena.

Il solo operatore può chiedere al coordinatore il consenso specifico se il processo di invio si è fermato con errore HTTP, senza riscontro positivo di registrazione e senza alcun avvio. Deve avere riscontri ripetuti del servizio inattivo, della versione precedente ancora integra e dell'assenza di una nuova versione visibile o pendente. Deve anche avere rigenerato in memoria tutti e cinque i transiti con impronte e dimensioni identiche. Il trasferimento dei singoli file rimane incerto. La quarantena non attesta la loro cancellazione dal servizio.

Calcolare `quarantine.approval(history[-1], mapping)` con la riga del registro privato e il contenuto JSON integro di `mapping.local.json`, entrambi verificati. Confrontare il pin con quello approvato. Ripetere i controlli manuali di accesso, persistenza e attività. Solo dopo il via, con il pin in `$pin`, è disponibile il comando seguente.

```powershell
.venv\Scripts\python.exe -B src\scripts\medium_campaign.py quarantine --intent $pin --http-error --replay-checked --owner-only --no-active-events --persistence-checked --json
```

Il comando effettua due controlli SDK distanziati di almeno 15 secondi e non carica né avvia nulla. Verifica identità, versioni, ingressi e risultato dell'ultimo rilascio, stato privato, assenza di attività, versioni esposte pronte e risposta HTTP 404 sulla versione successiva esplicita. Prima di rimuovere i soli transiti verificati, salva e rilegge l'impegno `quarantining`. In caso di interruzione in questa fase ripetere esclusivamente lo stesso comando con il pin già autorizzato e le stesse verifiche. La conclusione locale `quarantined` mantiene l'incertezza del trasferimento, uscita 3, `completed=false`, zero ricevute e nessun nuovo intento.

Per i lotti successivi il numero di lotto aumenta anche dopo la quarantena, mentre le versioni avanzano solo dopo un ritiro verificato. La coda conserva `separated=True`. Il worker si chiama `medium{versione}_b{lotto}.py`. Chiavi, raster, modelli, file e programmi del tentativo isolato rimangono esclusi. La preparazione locale richiede la cartella libera, salvo il prefisso esatto di file completi dello stesso tentativo locale interrotto. Con un prefisso incompleto o discordante fermarsi.

Una pubblicazione remota tardiva resta possibile tra controlli distinti. Verificare che il programma approvato vincoli il nome e l'impronta del worker prima dell'esecuzione e i due archivi prima del calcolo. Il client ricontrolla versioni, ingressi e assenza di successori, anche a ridosso della registrazione e del lancio. Qualsiasi cambiamento rilevato ferma il processo senza rilancio. Il servizio non offre una prenotazione atomica della versione tramite questa procedura.

## Isolare risultati fuori pagina

Se il produttore segnala esattamente `word_out_of_frame` durante la normalizzazione, il ritiro si arresta in `downloaded`. L'operatore verifica il grezzo in memoria, le singole chiavi e la provenienza e concorda il perimetro del ritiro parziale. Le altre anomalie bloccano comunque tutto il lotto. Deve restare almeno una pagina valida.

Per esprimere il consenso circoscritto, calcolare con `core.workspace.medium_campaign.held.approval(row, chiavi_sospese)` l'impronta di numero del lotto, chiavi esatte ordinate e SHA del risultato scaricato. Usare l'ultima riga verificata del registro e le sole chiavi difettose. Eseguire la ripresa locale una volta ottenuta l'autorizzazione.

```powershell
.venv\Scripts\python.exe -B src\scripts\medium_campaign.py resume --hold-frame $consenso --json
```

La fase registra e rilegge il consenso prima di salvare in `PATR-13/raw-hold.zip` il grezzo compresso originale e le prove di associazione delle sole pagine respinte. Conserva i sospesi precedenti in un archivio cumulativo di massimo 2.000.000 byte. Una parte interrotta è riprendibile soltanto quando coincide con il prefisso esatto dei byte attesi. Dopo la registrazione del consenso basta `resume` per continuare. Se manca un riscontro o un archivio non corrisponde al registro, conservare tutti i transiti e fermarsi.

Un processo indipendente controlla sia i sospesi sia le ricevute. Il confronto riguarda le sole pagine valide. `receipts.total` conta le ricevute valide, `receipts.held` i risultati isolati senza ricevuta. La pulizia verificata dei transiti può portare a `stage=cleaned` con `status=partial` e `completed=false`. La coda consuma tutte le chiavi inviate e blocca anche le copie dei raster originali o del modello. Il grezzo sospeso resta disponibile in privato per la diagnosi.
