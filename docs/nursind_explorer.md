# Nursind Explorer · piano di implementazione e registro di ripresa

## Punto di ripresa

| Campo | Valore |
|---|---|
| Prossima attività | M00.4 · eseguire test, build e confronto aggregato dei selettori |
| In corso | M00 (forme reali del censimento confermate; collaudo pendente) |
| Ultima completata | M00.1–M00.3 · ricognizione, matrice e fixture; nessuna milestone chiusa |
| Base osservata | Git a57c0ffa, branch feature/nursind-explorer. Verificare HEAD e modifiche locali a ogni ripresa |
| Blocco operativo di riferimento | Blocco 2-input, 16 lotti osservati, tre annidati sotto COSENZA |
| Dati operativi modificati dal piano | Nessuno |

### Prompt da copiare in una nuova sessione

> Riprendi Nursind Explorer da docs/nursind_explorer.md. Leggi le istruzioni del repository, il punto di ripresa e l'ultimo passaggio di consegne. Verifica lo stato reale del codice e dei test. Completa la prima milestone disponibile o continua quella in corso. Rispetta le dipendenze, non modificare dati operativi senza autorizzazione e non fare commit. Aggiorna nello stesso lavoro checklist, punto di ripresa, prove e prossimo passo. Se ti interrompi, indica esattamente da quale sottoattività ripartire.

### Regole di continuità

1. Leggere AGENTS.md, .github/copilot-instructions.md, README.md, llm.md, docs/codebase_map.md, docs/shared_logic_registry.md e le guide degli step interessati. Eseguire il protocollo di ricerca di AGENTS prima di introdurre funzionalità. Se manca rg, documentare la ricerca equivalente con git grep e git ls-files.
2. Controllare git status, git diff, git log -1 e gli artefatti indicati nell'ultimo passaggio. Non annullare modifiche altrui. Se il registro è superato, riconciliare prima codice e prove. Non dipendere dalla cronologia della chat.
3. Segnare la milestone in corso. Una casella corrisponde a un punto di arresto verificabile. Aggiornare dopo ogni sottoattività significativa, anche se la milestone richiede più sessioni.
4. Chiudere solo dopo i criteri di uscita e i controlli trasversali applicabili. Un test non eseguito resta da verificare. Registrare errori preesistenti separatamente e indicare come riprodurli. Se bloccati, proseguire solo su attività indipendenti.
5. Aggiornare la tabella iniziale e aggiungere una riga di diario in fondo. Proporre un messaggio di commit per modifiche sostanziali. Non creare commit senza richiesta esplicita.

## Obiettivo e confini

Aprire runs, espandere una cartella, visualizzare l'interfaccia adatta alla sua identità e risalire dai risultati alle evidenze disponibili. Il primo rilascio utile termina con M06. L'Explorer è inizialmente in sola lettura. Il Page Inspector esistente resta raggiungibile con le sue azioni. L'esecuzione di processi dalla nuova UI è un'estensione separata.

| Traguardo | Dipendenze | Risultato verificabile |
|---|---|---|
| M00 | — | Baseline e campioni sintetici |
| M01 | M00 | Contratti e risolutore condiviso |
| M02 | M01 | Il censimento crea e aggiorna blocco e lotti |
| M03 | M02 | CLI e orchestratori concordano sul perimetro |
| M04 | M01 | API dell'albero con lettura limitata |
| M05 | M04 | Explorer navigabile con URL ripristinabili |
| M06 | M02, M05 | Dashboard di blocco e lotto, primo rilascio |
| M07 | M06 | Documenti, parsed ed effective nella stessa pagina |
| M08 | M07 | Inventario, integrazioni, filtri e consegne |
| M09 | M03, M08 | Collaudo e adozione controllata |
| M10 | M09, decisione esplicita | Azioni operative dalla UI |

Ordine predefinito numerico. Dopo M01 si può anticipare M04 e M05 usando i campioni se il censimento è bloccato. Prima di M09 completare entrambi i percorsi.

## Decisioni di progetto da mantenere

- Conservare la navigazione reale del filesystem, inclusi raggruppamenti come COSENZA. Il catalogo del blocco stabilisce quali lotti partecipano ai batch. Una cartella trovata nel tree non diventa automaticamente un lotto operativo.
- Il censimento inizializza il blocco e aggiorna il suo inventario. Il manifest di blocco contiene origine, data, revisione del censimento, riepilogo, riferimenti ai lotti e inventario dei file senza lotto. Ogni manifest di lotto contiene identità stabile, origine, inventario, quesito, configurazione, percorsi e regole di consegna. Per inventari grandi usare indici relativi verificabili con hash e numero di record. Evitare due copie autorevoli dello stesso dato.
- Contratto proposto per i nuovi manifest.json: schema_version, kind (block o lot), id, name, revision. Il blocco registra per ogni lotto id, manifest relativo, enabled e revisione attesa. Il lotto registra block_id. ID persistenti distinti dal nome e dalla posizione. Tutti i riferimenti locali sono relativi al manifest proprietario e confinati alla radice ammessa.
- Gli artefatti semantici mantengono run_manifest.json, stage e generation. Il risolutore li presenta alla UI come kind=artifact e type=stage. Per scan, documents, integration e delivery verificare prima i formati reali. Se manca un manifest usare un riferimento tipizzato del lotto e un lettore verificato. Non inventare generazioni né riscrivere pubblicazioni storiche.
- Leggere solo la generazione pubblicata tramite le utility esistenti. Non sommare versioni storiche. Separare disponibilità, integrità, aggiornamento e copertura. Un dato sconosciuto resta tale. Un errore in un nodo non deve impedire di aprire i fratelli.
- Mantenere --run e --lot, inclusa la selezione multipla ove prevista. Aggiungere --manifest come scorciatoia esplicita nei comandi compatibili. Percorsi di default sempre disponibili. Precedenza proposta: opzione esplicita, configurazione del lotto, default dello step. Verificare compatibilità con i vincoli di pubblicazione prima di ammettere override.
- Riutilizzare React, Vite, Tailwind, Animate UI, Radix e i componenti esistenti. Preferire shadcn dove utile. Il viewer attuale usa JS/JSX. Una migrazione generale a TypeScript non è un prerequisito. Il manifest dichiara dati e tipi, mai codice, componenti da importare o comandi da eseguire.

## Fase A · Contratti e censimento

### M00 · Fotografare il comportamento attuale

- [x] M00.1 Tracciare chi produce e legge indice.json, censimento/inventory.json, censimento/manifest.json, pipeline.json e run_manifest.json. Distinguere CLI V2, vecchio supervisore, notebook e strumenti di consegna. Partire da docs/semantic_pipeline_v2.md, src/core/semantic/cli.py, src/core/integration/review.py, src/core/tools/consegna/plan.py e src/core/pipeline/supervisor.py.
- [x] M00.2 Documentare in docs/explorer_contracts.md la matrice produttore, percorso, campi, lettori, criterio di validità e destinazione futura. Inventariare anche URL, cache, revisioni, note, PDF e merge di tools/page-inspector/server.py e src/ sotto la stessa cartella.
- [x] M00.3 Creare fixture temporanee sintetiche con blocco, due lotti omonimi in gruppi diversi, cartella libera, lotto disabilitato, lotto parziale, più generazioni, manifest guasto e vecchia run priva di manifest. Nessun dato personale o ID Drive reale.
- [ ] M00.4 Rilevare test e build iniziali. Salvare conteggi e anomalie della selezione attuale. Sul Blocco 2 usare solo letture aggregate, senza enumerare i documenti se bastano gli indici.

**Uscita** — Una nuova sessione può riprodurre le differenze fra selettori e avviare il viewer su dati sintetici. Sono noti i campi che una migrazione rischia di perdere.

### M01 · Definire il contratto e il risolutore

- [ ] M01.1 Specificare esempi JSON validi e invalidi, versionamento, semantica dei percorsi, identità dopo rinomina e collisioni Windows. Definire quando un nuovo schema richiede una migrazione.
- [ ] M01.2 Riutilizzare src/core/config.py, paths.py, semantic/publication.py e generation_storage.py. Collocare in src/core/manifest/ solo la logica mancante, separando validazione, risoluzione e catalogo. Esporre descrittori comuni per CLI e server.
- [ ] M01.3 Definire comportamento per manifest assente, corrotto, versione ignota, catalogo incoerente e pubblicazione in corso. Un manifest dichiarato ma invalido blocca l'esecuzione interessata. Nel tree mostrare diagnosi e contenuto generico sicuro.
- [ ] M01.4 Testare riferimenti duplicati, sovrapposti, esterni, link e junction, differenze di maiuscole, nomi Unicode, rinomina e spostamento dell'intero blocco. Testare la lettura V2 senza scritture.

**Uscita** — Lo stesso nodo risolve allo stesso ID e tipo da API Python e lettore CLI anche dopo lo spostamento del blocco. Nessun tipo dipende dal nome della directory.

### M02 · Integrare il censimento e preparare la migrazione

- [ ] M02.1 Separare acquisizione, riconciliazione e pubblicazione. Supportare inizializzazione da sorgente e import offline da indice e censimento esistenti. Conservare file fuori perimetro, quesiti, configurazioni e associazioni manuali. Segnalare ambiguità senza assegnazioni arbitrarie.
- [ ] M02.2 Definire un'anteprima senza scritture operative con aggiunti, spostati, rimossi, invariati, conflitti, campi non mappati e dipendenze interessate. Una scansione incompleta non prova la rimozione di un elemento.
- [ ] M02.3 Progettare una pubblicazione coerente tra più file. Preparare revisioni immutabili, verificare hash e riferimenti, poi sostituire atomicamente il puntatore di blocco sotto lock. Il lettore usa la revisione di lotto vincolata dal blocco. Eventuali manifest locali di accesso diretto devono verificare il vincolo e poter essere ripristinati. Documentare come recuperare un'interruzione.
- [ ] M02.4 Dimostrare idempotenza, conservazione degli ID e delle configurazioni, esecuzione concorrente e interruzioni prima e dopo il cambio del puntatore. Segnalare gli step da aggiornare senza cancellare o rigenerare artefatti.

**Uscita** — Su copia sintetica due censimenti identici non cambiano la revisione dei contenuti. Dopo ogni interruzione il lettore vede una versione coerente o un errore esplicito. Parsed, effective e storico integrazioni restano intatti.

### M03 · Unificare CLI e orchestratori

- [ ] M03.1 Sostituire le ricerche indipendenti nella CLI semantica, review, runner attivo e consegne con la selezione condivisa. Mantenere separati orchestrazione e logica dei singoli step. Preservare i raggruppamenti specifici delle consegne e i casi legacy ancora usati.
- [ ] M03.2 Verificare --run, --lot, --manifest, default e override. Rifiutare selezioni ambigue, combinazioni incompatibili e output sovrapposti. Conservare l'obbligo del lotto singolo dove richiesto. Documentare i comandi effettivi in PIPELINE_COMMANDS.md.
- [ ] M03.3 Verificare che un errore di lotto non fermi gli altri, che il riepilogo riporti l'esito parziale e il codice di uscita sia non zero. Tenere la review esterna al runner automatico.
- [ ] M03.4 Confrontare in anteprima gli ID selezionati dai diversi consumatori, distinguendo lotti eleggibili e gruppi di consegna. Spiegare ogni scarto rispetto alla baseline, compresi i tre percorsi sotto COSENZA.

**Uscita** — Sullo stesso catalogo i consumatori concordano sul perimetro richiesto. Nessun lotto viene duplicato o saltato silenziosamente.

## Fase B · Explorer e primo rilascio

### M04 · Esporre il filesystem tramite API in sola lettura

- [ ] M04.1 Estendere tools/page-inspector/server.py con route sottili per radice, figli paginati, dettaglio e anteprima. Documentare richieste e risposte. Restituire ID opaco, nome, tipo, revisione, espandibilità, capacità e diagnostica. Riutilizzare Catalog e i controlli di lettura coerente dove applicabili.
- [ ] M04.2 Risolvere ogni richiesta entro la radice runs configurata. Rifiutare traversal anche codificato, percorsi assoluti o UNC, link e junction esterni. Escludere credenziali, lock, database interni e file temporanei dalle anteprime. Renderizzare testo inerte e limitare dimensioni, righe e formati. Nessun download remoto automatico.
- [ ] M04.3 Caricare un livello alla volta. Ordinamento stabile, cursore, cache per revisione e invalidazione al cambio di pubblicazione. Rendere esplicita una revisione scaduta. Non aprire PDF, OCR o generazioni storiche per mostrare la radice.
- [ ] M04.4 Testare cartelle grandi, errori di accesso, file scomparsi, cambio di generazione durante la lettura, richieste manipolate e regressioni delle route esistenti. Misurare richieste e file aperti.

**Uscita** — Espandere un ramo legge solo quanto necessario a quel livello. Un nodo danneggiato rimane isolato. Nessuna richiesta permette di leggere fuori da runs.

### M05 · Costruire la navigazione e il registro delle viste

- [ ] M05.1 Aggiungere una route Explorer separata in tools/page-inspector/src/. Conservare URL e funzioni dell'Inspector. Sidebar ridimensionabile, breadcrumb, focus visibile, espansione con tastiera, stati di attesa, vuoto, errore e riprova.
- [ ] M05.2 Registrare componenti locali per kind, type e versioni supportate. Aggiungere vista cartella e anteprime limitate JSON, CSV e testo. Un tipo sconosciuto mostra il motivo del fallback. Nessuna esecuzione di contenuti provenienti dal filesystem.
- [ ] M05.3 Riutilizzare inspector-cache.js e catalog-view.js dove compatibili. URL con selezione ripristinabile, indietro/avanti, refresh e apertura diretta. Annullare richieste superate e impedire che risposte lente sostituiscano il nodo corrente.
- [ ] M05.4 Introdurre test UI ripetibili se mancanti e documentarne il comando. Verificare due lotti omonimi, navigazione rapida, accessibilità da tastiera, refresh, viewport stretto e build Vite.

**Uscita** — Da un URL aperto in una nuova scheda si ritrovano selezione e antenati corretti. Un file generico si apre senza attivare un viewer specializzato.

### M06 · Dashboard automatiche di blocco e lotto

- [ ] M06.1 Blocco: mostrare provenienza e data del censimento, lotti abilitati, mancanti e problematici. Tabella filtrabile con collegamenti diretti e confronto delle coperture. Caricare i riepiloghi progressivamente.
- [ ] M06.2 Lotto: mostrare quesito, inventario, configurazione effettiva, sequenza degli step, ultima pubblicazione verificata, dipendenze obsolete e collegamenti agli artefatti. Separare le cartelle fisiche dagli output attesi ma assenti.
- [ ] M06.3 Definire per ogni metrica fonte, numeratore, denominatore, unità e trattamento dei mancanti. Distinguere PDF censiti, documenti estratti, pagine complete, parziali e con errori. Calcolare rapporti aggregati su totali omogenei. Evitare medie di percentuali e conteggi doppi tra parsed ed effective.
- [ ] M06.4 Collaudare dal tree un blocco, un gruppo, un lotto e un artefatto. Confrontare i valori con fixture note, incluse copertura ignota e generazione obsoleta. Fornire una procedura dimostrativa breve.

**Uscita MVP** — Aprendo una cartella rinominata con manifest valido compare la dashboard giusta. Se manca il manifest resta la navigazione generica. Le metriche sono verificabili senza scansione integrale dei documenti.

## Fase C · Viewer specializzati e tracciabilità

### M07 · Integrare il Page Inspector

- [ ] M07.1 Estrarre senza duplicare le parti riutilizzabili di main.jsx, inspector-v2.jsx, page-views.jsx e semantic-view.js. Collegare documents, parsed ed effective alle API esistenti e a src/core/semantic/inspection.py.
- [ ] M07.2 Mantenere lotto, documento, pagina, zoom e posizione passando fra viste compatibili. Verificare revisione del layout, rotazione e identità del PDF prima di sovrapporre evidenze. Se il documento manca mostrare una spiegazione, senza selezionare un altro file per somiglianza.
- [ ] M07.3 Visualizzare righe, date, timbrature, anomalie, lacune e provenienza parser, AI o manuale. Supportare riferimenti copiabili. Evidenziare parole, punti e bbox solo se verificati. Conservare la doppia vista PDF/ricostruzione e la consultazione senza PDF.
- [ ] M07.4 Verificare con pagine sintetiche ruotate, PDF assente, eventi protetti, pagina parziale e pubblicazione cambiata. Testare separatamente che note, revisioni e merge dell'Inspector originario continuino a funzionare.

**Uscita** — Passando da parsed a effective e poi al documento si conserva la pagina corretta. Nessuna evidenza vecchia viene presentata come attuale.

### M08 · Completare le viste per tipo

Ogni riga è una sottoattività indipendente da segnare completata nel diario con una fixture e un test di navigazione.

| ID | Vista | Prova di accettazione |
|---|---|---|
| M08.1 | Scan | Distinguere file censiti, acquisiti, mancanti ed errori. Aprire il documento solo quando associato con certezza |
| M08.2 | Integration | Mostrare storia, revisioni, conflitti, proposte e contributi AI diretti effettivamente disponibili. Distinguere proposte da effetti del merge |
| M08.3 | Filtered | Riconciliare input, trattenuti ed esclusi con la pubblicazione effective corretta. Mostrare motivazione e pagina di origine quando disponibili |
| M08.4 | Delivery | Mostrare gruppi, quesito, regole, copertura e conteggi. Collegare conteggio, turno, coppia, evento e pagina nei limiti degli ID disponibili |
| M08.5 | Collegamenti mancanti | Inventariare i passaggi privi di provenienza, mostrare il punto di interruzione e pianificare eventuali nuove versioni degli schemi senza attribuzioni dedotte |

**Uscita** — Una fixture completa consente la risalita dal conteggio alla pagina. Una incompleta si ferma sul primo riferimento assente. I risultati numerici coincidono con quelli prodotti dagli step.

## Fase D · Adozione e operatività

### M09 · Collaudare e adottare senza perdita di dati

- [ ] M09.1 Eseguire la suite integrata su dati sintetici e import offline isolato. Confrontare inventario, ID, configurazioni, hash delle pubblicazioni, storico accettato, coperture e conteggi prima e dopo. Provare il ritorno al lettore precedente.
- [ ] M09.2 Preparare un report di anteprima sul blocco reale in sola lettura. Riconciliare il totale osservato in M00 con lo stato corrente. Separare manifest mancanti, conflitti e problemi preesistenti. Nessuna riesecuzione OCR, parsing o merge per attivare l'Explorer.
- [ ] M09.3 Solo con autorizzazione alla migrazione operativa, pubblicare su un perimetro pilota coerente e poi sul blocco. Arrestarsi se cambiano sorgenti o revisioni fra anteprima e applicazione. Verificare lettura da CLI, orchestratori e UI. Conservare il punto di ritorno.
- [ ] M09.4 Aggiornare README, guide, mappa del codice e registro della logica condivisa. Rimuovere lettori duplicati solo dopo verifica di tutti i consumatori. La cancellazione di indice.json, pipeline.json, censimento/ o dati storici richiede una decisione distinta.

**Uscita** — Esito del collaudo e stato di adozione riportati separatamente. Se manca l'autorizzazione, registrare «collaudato su copia, adozione sospesa». Nessuna consegna viene rilasciata automaticamente.

### M10 · Estensione facoltativa per azioni operative

- [ ] M10.1 Concordare le azioni abilitate. Prevedere un'anteprima di scope, dipendenze, riuso, scritture e conflitti prima dell'avvio.
- [ ] M10.2 Esporre operazioni predefinite sul runner condiviso. Validare origine e richieste di scrittura, limitare accesso locale, impedire comandi arbitrari e doppio avvio. Usare lock, journal e riferimenti alle revisioni attese.
- [ ] M10.3 Mostrare progressi, attese, annullamento sicuro, riapertura di un job e report finale. Provare disconnessione del browser, errore parziale, pubblicazione concorrente e ripresa dopo interruzione.

**Uscita** — Solo operazioni esplicitamente abilitate partono dal viewer. Una seconda scheda ritrova il job senza duplicarlo. Nessun processo parte navigando il tree.

## Controlli trasversali e comandi di partenza

Usare l'ambiente del repository dalla radice. Scegliere i test pertinenti e aggiungere quelli nuovi al diario. I comandi seguenti sono una base da eseguire durante l'implementazione.

```powershell
git status --short
git log -1 --oneline
python -m pytest -q tests/test_config_paths.py tests/test_semantic_pipeline.py tests/test_pipeline_runner.py
python -m pytest -q tests/test_integration_review.py tests/test_consegna_blocco.py tests/test_shift_pipeline.py
python -m pytest -q tests/test_inspector_refresh.py tests/test_inspector_remote_pdf.py
npm --prefix tools/page-inspector run build
git diff --check
```

- Applicare le regole AGENTS a ogni workflow modificato. INFO predefinito su stderr, fasi, perimetro, contatori, tempo e attesa almeno ogni 15 secondi, ETA solo affidabile. Riepilogo dopo pubblicazione. Testare anche stallo, errore parziale, annullamento ove previsto, output normale, verbose e --json, codici di uscita e report. Riutilizzare logging_utils, completion e progress.
- Nessun nome di dipendente, testo OCR, credenziale o identificativo sensibile in log, fixture, URL di esempio o diario. Usare dati sintetici nei test e nelle schermate. Rimuovere gli output temporanei dei test.
- Per modifiche UI verificare anche il comportamento nel browser. La build da sola non copre navigazione, focus, gestione delle risposte tardive o ripristino dello stato.
- Se cambia un contratto, aggiornare nella stessa milestone schema, esempi, lettori, documentazione e test di regressione. Registrare decisioni che cambiano le dipendenze future.

## Diario delle sessioni

**2026-12-13 · Pianificazione** — Esaminati i punti di ingresso del viewer, i selettori e la pubblicazione V2. Nessuna implementazione o migrazione. Riprendere da M00.1 identificando il produttore effettivo del censimento e tutti i lettori del suo inventario.

**2026-12-13 · M00, baseline GitHub** — Branch dedicato da a57c0ffa (M 4.5). Il piano era stato rimosso da main, ripristinato dal genitore con le istruzioni della versione allegata. Il viewer /runs e le viste parsed/effective esistono già: non ricrearli. Ispezionati albero Git (527 voci, non troncato), ricerche indice.json, inventory.json, censimento, run_manifest.json, explorer, moduli e guide in docs/explorer_contracts.md. Non individuato il produttore del censimento di blocco tra i file tracciati; il mapping Drive è un altro workflow. M00.1 resta aperta per verifica locale. M00.2 matrice statica e M00.3 fixture aggiunte; M00.4 non eseguita perché il checkout remoto non è disponibile nell'ambiente. Nessun dato operativo toccato. Eseguire `python -m pytest -q tests/test_explorer_baseline.py tests/test_explorer.py`, i comandi baseline e il test JS `node --test tools/page-inspector/tests/explorer.test.js`. Confermare produttore/forme del censimento e conteggi aggregati locali, quindi chiudere M00 e iniziare M01.1. Commit autorizzato sul solo nuovo branch; main invariato.

**2026-12-13 · M00.1, riscontro locale** — HEAD osservato 4819080. L'operatore ha letto solo forma, campi e cardinalità dei tre JSON del Blocco 2: indice con 16 runs, inventario con 1.061 cartelle, 8.615 file e zero errori dichiarati, manifest classificato con 8.615 righe. La ricerca locale in src/notebooks ha trovato soltanto folder_mapping/scan.py, folder_mapping/service.py, supervisor.py, supervisor_census.py e consegna/plan.py, già censiti. Nessun produttore del censimento di blocco individuato nel perimetro sorgente esaminato; registrato come provenienza esterna/non identificata, senza inventare la modalità di creazione. M00.1 chiusa per la ricognizione dei consumatori, non per l'identificazione del produttore storico; M02 dovrà supportare l'import offline indipendentemente da quest'ultimo. Dettagli e discrepanza group/gruppo in explorer_contracts.md. Non assumere che 8.615 righe equivalgano a 8.615 PDF unici, né che lot_id sia univoco a livello di sottolotto. Nessuna modifica operativa. Proseguire con M00.4: test, build e differenze aggregate tra selettori. M01 non ancora iniziata.

### Modello da aggiungere a ogni passaggio

- Data, milestone, sottoattività, stato e HEAD osservato
- File interessati e modifiche locali ancora da conservare
- Decisioni prese e conseguenze per le milestone successive
- Comandi eseguiti, risultati misurati, test falliti o non eseguiti
- Dati toccati, eventuale ripristino e percorsi dei report riproducibili
- Primo passo concreto successivo, blocchi e autorizzazioni ancora necessarie
