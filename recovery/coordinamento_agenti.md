# Nursind · regole per orchestratori, sessioni e agenti

**Un agente che parte da zero deve poter riprendere il lavoro dal registro e dai risultati indicati, senza chat, memoria personale o analisi da rifare.**

## Prima di partire

1. Leggi `recovery/PROBLEMI.md`, unico registro locale. Se manca, chiedi il percorso al coordinatore. Solo la chat principale lo aggiorna e decide le modifiche a `CRITERI.md`. Gli agenti comunicano direttamente esiti e problemi. Per le revisioni segui `recovery/PIANO_REVISIONI.md`. Conserva `accepted/` e lo storico originale.
2. Controlla incarichi attivi, revisione, vincoli e prove salvate. Segnala ipotesi deboli. Ripeti un controllo solo se nuove evidenze lo giustificano.
3. Il coordinatore assegna un responsabile per ID e precisa perimetro, risultato, verifiche e scritture consentite. Nessun tetto numerico alle sessioni. Parallelizza solo incarichi autorizzati e indipendenti, secondo le risorse disponibili. La priorità non autorizza l’avvio.

## Quali file sono ammessi

- **Prima di ogni sessione** la chat principale indica nel registro cosa leggere, dove guardare l’esito e quali percorsi saranno creati o modificati, anche se la risposta è «nessuno». Alla fine comunica percorsi effettivi, ingombro e cosa è eliminabile. Segnala gli scostamenti prima di scrivere.
- **Un solo spazio eliminabile** per i materiali temporanei autorizzati di un incarico, `runs/diagnostics/<ID>/temporanei/`. Crealo solo se serve. Deve poter essere rimosso in blocco a lavoro fermo senza perdere risultati, prove o possibilità di ripresa. Non cancellare l’intera cartella delle diagnosi.
- **Di norma, nessun nuovo file.** Lavora in memoria. Controlla prima le scritture automatiche dei comandi. Il divieto comprende esportazioni intermedie, copie, script di prova, log su disco e cartelle per sessione.
- **Rettifica o sostituzione.** Verifica il risultato prima di sostituire il file previsto dall’incarico, nello stesso percorso. Niente versioni numerate o datate. Preserva originali, ricevute e dati di ripristino.
- **Solo il report finale può essere creato senza conferma.** Se basta il registro, usa quello. Altrimenti mantieni un solo report per risultato, condiviso fra persone e agenti. Aggiornalo sul posto e collegalo alla voce. Usa `runs/<nome>/` per i conteggi o `runs/diagnostics/<attività>/` per le diagnosi.
- **Per ogni altro nuovo file chiedi prima conferma all’utente.** Indica scopo, percorso, quantità, ingombro stimato e durata. Se manca un file necessario alla sicurezza, sospendi solo l’operazione interessata. Rimuovi i temporanei autorizzati a fine uso.

## Come lasciare il lavoro

- Comunica direttamente al coordinatore problemi ed esiti, anche parziali o a saldo zero. Prima di fermarti verifica che dal registro e dall’eventuale report si ricavino questi tre elementi.
  - **Mandato** · ID, responsabile, ora, obiettivo, perimetro, vincoli e revisione.
  - **Risultato** · fonti e percorsi, metodo, variazioni, verifiche e prova consultabile. Distingui simulato, applicato e consegnato.
  - **Ripresa** · ultimo punto verificato, cosa evitare di ripetere, blocco e prossimo passo concreto con criterio di riuscita.
- Il coordinatore acquisisce `Local\NursindRecoveryRegisterV1`, rilegge il registro, aggiorna la stessa riga e salva in modo atomico. Libera il mutex anche in caso di errore. I casi irrisolti tornano al coordinatore e restano aperti fino a prova verificata.

## Dati e percorsi

- **Un solo writer** per `runs/.workspace.sqlite`, assegnato dal coordinatore. Nessuna copia del DB. Prima di scrivere verifica revisione, impronte, alias e fonti protette. Conserva ID e storico, prova il ripristino selettivo e verifica il risultato rileggendolo.
- Niente nominativi nel registro o nei report condivisi. Nessun dato operativo in Git.
- Riusa logica e prove salvate. Niente nuovi OCR o letture AI senza mandato. Escludi dai riesami e dai campioni le chiavi di `recovery/accepted/pages.csv` (SHA del PDF e pagina, alias inclusi), salvo il sottoinsieme espressamente autorizzato.
- Prima di aggiungere una timbratura, dimostrane l’assenza anche sui riferimenti equivalenti. Correggi per ID solo se il valore precedente coincide. Una prova parziale non certifica l’intera pagina.
- Separa fedeltà della trascrizione, stato READY, abbinamento e consegna. Conserva le timbrature valide anche da REVIEW e le spaiate. Non inventare coppie. Pubblica solo nel perimetro autorizzato, verificando destinatari, file e ricevuta.

## Revisioni e criteri

- Ogni lettura AI effettiva va registrata, anche con zero eventi. Una lettura integrale riuscita conferma la copertura anche con gap. Distingui letture parziali, fallimenti e integrazione verificata.
- Il writer tratta subito una pagina alla volta, integra le variazioni dimostrate e rilegge il risultato. Isola i conflitti reali senza bloccare le altre pagine.
- Cerca il beneficio concreto. Registra gli errori rari e valuta gravità, frequenza e costo delle verifiche inutili. Correggi il singolo caso quando basta. Generalizza un criterio solo se migliora i risultati su pagine indipendenti, misurando anche gli errori che lascerebbe passare.
