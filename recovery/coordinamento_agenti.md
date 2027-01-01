# Nursind · regole per orchestratori, sessioni e agenti

<a id="ripresa"></a>
## Ripartire da una chat nuova

Usa la radice della copia locale del progetto Nursind aperto. I percorsi partono da lì. Il solo clone Git non contiene il registro e le prove private. La ripresa deve funzionare senza memoria né cronologia delle chat.

1. Leggi `AGENTS.md`, `.github/copilot-instructions.md`, le istruzioni di progetto richiamate e questa guida.
2. Leggi `recovery/PROBLEMI.md#ripresa` da **INIZIO RIPRESA** a **FINE RIPRESA**. È l’unica fonte per stato, squadra e permessi. Se manca il registro, chiedi dove trovarlo. Non ricostruire i mandati dallo storico.
3. Leggi `recovery/PIANO_REVISIONI.md#ripresa` fino a **Fine sintesi**, poi controlla data, revisione e perimetro di `recovery/ULTIMA_RUN.md` e le sezioni applicabili di `recovery/CRITERI.md`. Apri solo le righe per ID e i riscontri necessari. Segnala incoerenze, dipendenze mancanti e ipotesi deboli. Tieni sospese le sole attività coinvolte.

<a id="prompt"></a>
### Due prompt da copiare

**Modalità predefinita · solo il punto della situazione**

```text
Nel progetto Nursind aperto segui recovery/coordinamento_agenti.md#ripresa
come coordinatore, senza memoria né chat precedenti. Riporta situazione,
incongruenze, priorità e proposta di incarichi paralleli.
Solo lettura dei documenti, nessuna assegnazione o esecuzione.
```

**Per delegare i mandati ancora validi**

```text
Nel progetto Nursind aperto segui recovery/coordinamento_agenti.md#ripresa
come coordinatore, senza memoria né chat precedenti. Delega a sessioni
esecutive dedicate solo i mandati già validi nel registro, in parallelo
se indipendenti. Non rinnovare o ampliare i permessi. Non eseguire tu gli incarichi.
```

## Dall’assegnazione al rientro

Il **coordinatore** pianifica, assegna, coordina le dipendenze, valuta gli esiti e aggiorna piano e registro. Non svolge mai i singoli incarichi, nemmeno dopo «procedi». Solo le **sessioni esecutive incaricate** fanno verifiche operative, anche in sola lettura, su revisione, codice effettivo, processi, dati e stato dei servizi.

- **Pronti da proporre.** Il lavoro è definito. Passa fra gli **Autorizzati da assegnare** solo con un mandato esplicito dell’utente registrato e ancora valido per quell’azione. Un incarico concluso o senza mandato valido non è eseguibile, qualunque sia la priorità.
- **Prelievo.** Prima di assegnare, rileggi sotto mutex gli **Attivi**, la riga dell’ID e il mandato. Nello stesso passaggio registra un solo responsabile e conserva perimetro, prove, esito atteso, verifiche e scritture consentite. L’esecutore rilegge la riga, conferma la presa in carico e verifica i prerequisiti prima di agire. Annota l’ora della conferma e, se disponibile, l’ID per contattare la sessione.
- **In parallelo.** Delega gli incarichi autorizzati e indipendenti senza tetti prefissati. Se tutte le sessioni sono occupate, lascia gli altri in coda.
- **Bloccati.** Se manca un prerequisito o il mandato è dubbio, ferma il passo interessato e segnala l’ultimo punto verificato.
- **Da riconciliare.** Se al subentro manca il recapito o la sessione è irraggiungibile, evita duplicazioni. Prima di riassegnare fai riconciliare attività, processi, risultati e ricevute da un esecutore autorizzato. Un esito esterno incerto resta aperto. Mai reinviare alla cieca.
- **Rientro.** Ogni esecutore riferisce direttamente al coordinatore a ogni passaggio significativo e prima di fermarsi, anche con esito parziale o a saldo zero. Bastano ID, esito, prova, ostacolo e prossima azione. Ripeti un controllo concluso solo in presenza di nuovi elementi.

## Branch e worktree Git

Usa di preferenza la stessa copia di lavoro, coordinando le scritture. Riusa branch e worktree esistenti. **Prima di creare qualsiasi nuovo branch o worktree chiedi conferma esplicita all’utente.** Indica il motivo concreto, le alternative, il nome del branch o il percorso del worktree, la durata e come e quando rimuoverlo. Un generico «procedi» non basta. In attesa di conferma sospendi solo la parte interessata e avvisa il coordinatore.

## Quali file sono ammessi

- **Prima di ogni sessione** la chat principale indica nel registro cosa leggere, dove guardare l’esito e quali percorsi saranno creati o modificati, anche se la risposta è «nessuno». Alla fine comunica percorsi effettivi, ingombro e cosa è eliminabile. Segnala gli scostamenti prima di scrivere.
- **Un solo spazio eliminabile** per i materiali temporanei autorizzati di un incarico, `runs/diagnostics/<ID>/temporanei/`. Crealo solo se serve. Deve poter essere rimosso in blocco a lavoro fermo senza perdere risultati, prove o possibilità di ripresa. Non cancellare l’intera cartella delle diagnosi.
- **Di norma, nessun nuovo file.** Lavora in memoria. Controlla prima le scritture automatiche dei comandi. Il divieto comprende esportazioni intermedie, copie, script di prova, log su disco e cartelle per sessione.
- **Rettifica o sostituzione.** Verifica il risultato prima di sostituire il file previsto dall’incarico, nello stesso percorso. Niente versioni numerate o datate. Preserva originali, ricevute e dati di ripristino.
- **Solo il report finale può essere creato senza conferma.** Se basta il registro, usa quello. Altrimenti mantieni un solo report per risultato, condiviso fra persone e agenti. Aggiornalo sul posto e collegalo alla voce. Usa `runs/<nome>/` per i conteggi o `runs/diagnostics/<attività>/` per le diagnosi.
- **Per ogni altro nuovo file chiedi prima conferma all’utente.** Indica scopo, percorso, quantità, ingombro stimato e durata. Se manca un file necessario alla sicurezza, sospendi solo l’operazione interessata. Rimuovi i temporanei autorizzati a fine uso.

## Come lasciare il lavoro

Solo il coordinatore aggiorna il registro e decide le modifiche a `recovery/CRITERI.md`. A ogni cambio significativo, dal mandato alla chiusura, acquisisce il mutex `Local\NursindRecoveryRegisterV1`, rilegge il registro e aggiorna **blocco di ripresa e riga dell’ID nello stesso salvataggio atomico**. Libera il mutex anche in caso di errore. Riassume in testa la situazione corrente e mantiene nella riga i riferimenti per ripartire.

- **Mandato** · ID, data e ora, responsabile, stato, obiettivo, perimetro, autorizzazione e limiti residui, dipendenze, vincoli e revisione.
- **Riscontri** · fonti e percorsi, metodo, variazioni, verifiche e prova consultabile. Distingui misurato, simulato, applicato e consegnato.
- **Ripresa** · ultimo punto verificato, cosa non ripetere, blocco, prossima azione, chi la prende in carico e criterio di riuscita.

Prima di cambiare chat rileggi il blocco e le righe attive. Chiudi solo dopo aver verificato le prove rispetto al mandato. Ogni questione irrisolta torna al coordinatore e rimane nel registro.

## Dati e percorsi

- **Un solo writer** per `runs/.workspace.sqlite`, assegnato dal coordinatore. Nessuna copia del DB. Prima di scrivere verifica revisione, impronte, alias e fonti protette. Conserva ID e storico, prova il ripristino selettivo e verifica il risultato rileggendolo.
- Niente nominativi nel registro o nei report condivisi. Nessun dato personale o operativo in Git. Conserva `recovery/accepted/` e lo storico originale.
- Riusa logica e prove salvate. Niente nuovi OCR o letture AI senza mandato. Escludi dai riesami e dai campioni le chiavi di `recovery/accepted/pages.csv` (SHA del PDF e pagina, alias inclusi), salvo il sottoinsieme espressamente autorizzato.
- Prima di aggiungere una timbratura, dimostrane l’assenza anche sui riferimenti equivalenti. Correggi per ID solo se il valore precedente coincide. Una prova parziale non certifica l’intera pagina.
- Separa fedeltà della trascrizione, stato READY, abbinamento e consegna. Conserva le timbrature valide anche da REVIEW e le spaiate. Non inventare coppie. Pubblica solo nel perimetro autorizzato, verificando destinatari, file e ricevuta.

## Revisioni e criteri

- Ogni lettura AI effettiva va registrata, anche con zero eventi. Una lettura integrale riuscita conferma la copertura anche con gap. Distingui letture parziali, fallimenti e integrazione verificata.
- Il writer tratta subito una pagina alla volta, integra le variazioni dimostrate e rilegge il risultato. Isola i conflitti reali senza bloccare le altre pagine.
- Cerca il beneficio concreto. Registra gli errori rari e valuta gravità, frequenza e costo delle verifiche inutili. Correggi il singolo caso quando basta. Generalizza un criterio solo se migliora i risultati su pagine indipendenti, misurando anche gli errori che lascerebbe passare.
