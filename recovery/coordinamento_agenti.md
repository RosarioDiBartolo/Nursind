# Nursind · regole per orchestratori, sessioni e agenti

<a id="ripresa"></a>
## Ripartire da una chat nuova

Usa la radice della copia locale del progetto Nursind aperto. I percorsi partono da lì. Il solo clone Git non contiene il registro e le prove private. La ripresa deve funzionare senza memoria né cronologia delle chat.

1. Leggi `AGENTS.md`, `.github/copilot-instructions.md`, le istruzioni di progetto richiamate e questa guida.
2. Leggi `recovery/PROBLEMI.md#ripresa` da **INIZIO RIPRESA** a **FINE RIPRESA**. È l’unica fonte per stato, squadra e permessi. Se manca il registro, chiedi dove trovarlo. Non ricostruire i mandati dallo storico.
3. Consulta [Solo problemi aperti](APERTI.md). Se la vista manca o differisce dalla sezione del registro [descritta qui](#vista), usa quella sezione. Il coordinatore rigenera la vista alla prima scrittura consentita.
4. Leggi `recovery/PIANO_REVISIONI.md#ripresa` fino a **Fine sintesi**, poi controlla data, revisione e perimetro di `recovery/ULTIMA_RUN.md` e le sezioni applicabili di `recovery/CRITERI.md`. Apri solo le righe per ID e i riscontri necessari. Segnala incoerenze, dipendenze mancanti e ipotesi deboli. Sospendi solo i passi coinvolti.

<a id="eff-01"></a>
### Dalla diagnosi al risultato · EFF-01

Applica sempre EFF-01 insieme a PRIO-01, AUTO-01 e PAR-01. Restano invariati i mandati, le protezioni e le condizioni d’uso delle fonti.

1. Per ogni anomalia stima quante pagine dell’intero patrimonio può interessare. Distingui la popolazione pertinente, le pagine verificabili e quelle ancora escluse.
2. Privilegia soluzioni generali e riutilizzabili. Verifica la correzione su casi indipendenti e cerca controesempi. Se regge, applicala a tutta la popolazione pertinente già autorizzata. Se il mandato consente solo la diagnosi, registra il limite e conserva il confronto.
3. Rileggi gli esiti e misura il beneficio prima e dopo per B1, B2 e la loro unione. Conta ogni pagina fisica una sola volta nell’unione usando SHA del PDF e numero di pagina.
4. Separa i riscontri su timbrature già attive, le nuove timbrature recuperate, le rettifiche, le nuove conferme documentali e le variazioni di turno. Per ogni risultato indica cosa hai simulato, applicato e verificato.
5. Chiudi ogni problema o documenta l’impedimento concreto, le prove conservate e il prossimo passo. Rinvia gli approfondimenti individuali di scarso rendimento conservando chiavi e condizioni di ripresa. Prepara il lavoro successivo mentre procedono le attività indipendenti.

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

Il **coordinatore** pianifica, assegna, coordina le dipendenze, valuta gli esiti e aggiorna piano e registro. Non svolge i singoli incarichi, nemmeno dopo «procedi». Solo le **sessioni esecutive incaricate** svolgono le verifiche operative, anche in sola lettura, su revisione, codice effettivo, processi, dati e stato dei servizi.

- **Mandato.** Porta fra gli **Autorizzati da assegnare** gli obiettivi coperti da un mandato utente valido e registrato. Lascia fra i **Pronti da proporre** il lavoro che richiede un’estensione. Segui PRIO-01, completa prima i problemi avviati e dai precedenza ai passi che sbloccano altre attività.
- **Presa in carico.** Prima di assegnare, rileggi sotto mutex gli **Attivi**, la riga dell’ID e il mandato. Registra nello stesso passaggio un responsabile, perimetro, prove, risultato atteso, verifiche e scritture consentite. L’esecutore rilegge la riga, conferma la presa e verifica i prerequisiti. Annota l’ora della conferma e il recapito della sessione se disponibile.
- **In parallelo.** Delega le attività indipendenti senza tetti prefissati. Se tutte le sessioni sono occupate, lascia le altre attività in coda. Coordina le scritture sugli stessi percorsi.
- **Autonomia.** Per raggiungere l’obiettivo autorizzato prosegui nello stesso incarico con i campioni, i piloti, gli esperimenti, le verifiche e gli sviluppi pertinenti. Non chiedere una nuova conferma a ogni passo. Conserva perimetro, limiti, condizioni di arresto e permessi già validi. Un mandato di sola lettura resta tale. Servono autorizzazioni specifiche per scritture sul DB, pubblicazioni, invii, nuovi costi o servizi e accesso a dati protetti.
- **Verifica.** Parti dalle prove salvate e da una prova mirata. Cerca controesempi su PDF indipendenti, misura errori e beneficio. Se il risultato regge, estendi la verifica nel perimetro consentito. Correggi o adotta solo se già autorizzato. Rileggi il risultato, misura il saldo, conserva le prove e rimuovi i temporanei. Dopo un pilota o una scoperta esegui anche il prossimo passo utile consentito.
- **Bloccati.** Se manca un prerequisito o un permesso, segnala il punto raggiunto e la condizione precisa per ripartire. Continua il lavoro indipendente.
- **Da riconciliare.** Se al subentro manca il recapito o la sessione è irraggiungibile, fai riconciliare attività, processi, risultati e ricevute da un esecutore autorizzato prima di riassegnare. Un esito esterno incerto resta aperto. Mai reinviare alla cieca.
- **Rientro.** Ogni esecutore riferisce direttamente al coordinatore a ogni passaggio significativo e prima di fermarsi, anche con esito parziale o a saldo zero. Indica ID, esito, prova, ostacolo e prossima azione. Ripeti un controllo concluso solo in presenza di nuovi elementi.

## Branch e worktree Git

Usa di preferenza la stessa copia di lavoro, coordinando le scritture. Riusa branch e worktree esistenti. **Prima di creare qualsiasi nuovo branch o worktree chiedi conferma esplicita all’utente.** Indica il motivo concreto, le alternative, il nome del branch o il percorso del worktree, la durata e come e quando rimuoverlo. Un generico «procedi» non basta. In attesa di conferma sospendi solo la parte interessata e avvisa il coordinatore.

## Quali file sono ammessi

- **Prima di iniziare** il coordinatore registra fonti, risultato atteso e percorsi da creare o modificare, anche se sono «nessuno». Segnala gli scostamenti al coordinatore prima di scrivere. Al rientro indica percorsi effettivi, ingombro, cosa hai eliminato e cosa va conservato.
- **Lavora in memoria quando possibile.** Controlla anche le scritture automatiche dei comandi. Il mandato per l’obiettivo copre anche i temporanei necessari a piloti, campioni, esperimenti e test, salvo limiti espliciti. Creali senza chiedere ulteriori conferme. Usa solo `runs/diagnostics/<ID>/temporanei/`. A lavoro fermo verifica percorso e appartenenza, rimuovili appena non servono e controllane l’assenza. Preserva prove, originali, ricevute e possibilità di ripristino. Non cancellare l’intera cartella delle diagnosi.
- **Risultati.** Se basta il registro, usa quello. Altrimenti puoi creare un solo report finale per risultato senza ulteriori conferme, nel rispetto del mandato. Aggiornalo sul posto dopo verifica e collegalo alla voce. Usa `runs/<nome>/` per i conteggi o `runs/diagnostics/<attività>/` per le diagnosi. Evita versioni numerate o datate.
- **Altri file.** Rispetta le scritture già autorizzate. Per un nuovo file fuori mandato chiedi conferma indicando necessità, percorso, quantità, ingombro stimato e durata. Se manca un file necessario alla sicurezza, sospendi solo il passo interessato.

## Come lasciare il lavoro

Solo il coordinatore aggiorna il registro e decide le modifiche a `recovery/CRITERI.md`. Per ogni ID conserva queste informazioni.

- **Mandato** · data e ora, responsabile, stato, obiettivo, perimetro, autorizzazione e limiti residui, dipendenze, vincoli e revisione.
- **Riscontri** · fonti e percorsi, metodo, variazioni, verifiche e prova consultabile. Distingui misurato, simulato, applicato e consegnato.
- **Ripresa** · ultimo punto verificato, cosa non ripetere, blocco, prossima azione, chi la prende in carico e criterio di riuscita.

Prima di cambiare chat rileggi il blocco, la vista e le righe attive. Verifica le prove rispetto al mandato. Chiudi ogni rilievo risolto e collega gli altri al problema di origine con responsabile, rischio, prova e condizione esatta per riprendere. Mantieni aperto il problema finché resta un punto irrisolto.

<a id="vista"></a>
### Vista dei problemi aperti

L’unica lista da aggiornare è in `recovery/PROBLEMI.md`, dopo **FINE RIPRESA** e prima degli incarichi, fra le righe `<!-- APERTI:INIZIO -->` e `<!-- APERTI:FINE -->`. Ogni riga aperta rimanda all’ID e alle prove. Rimuovila solo alla chiusura effettiva, conservando lo storico nel registro. Aggiorna la data della sezione solo quando ne cambia il contenuto. [Solo problemi aperti](APERTI.md) è una copia locale generata dal coordinatore. Non modificarla a mano.

A ogni modifica del registro il coordinatore opera sotto lo stesso mutex `Local\NursindRecoveryRegisterV1`.

1. Rileggi il registro. Aggiorna blocco di ripresa, riga dell’ID e problemi aperti nello stesso salvataggio atomico.
2. Estrai dal registro salvato le righe interne ai marcatori, senza i marcatori. Considera solo righe intere identiche ai delimitatori. Richiedi una sola coppia nell’ordine previsto. Se manca o è ambigua, segnala il problema e conserva l’ultima vista valida.
3. Mantieni il testo esatto con un solo a capo finale, in UTF-8 senza BOM. Confronta `recovery/APERTI.md` con l’estratto. Se manca o diverge, rigenerala con scrittura atomica dopo il registro. Rileggila e verifica l’identità dei byte.
4. Libera il mutex anche in caso di errore.

## Dati e percorsi

- **Un solo writer** per `runs/.workspace.sqlite`, assegnato dal coordinatore. Nessuna copia del DB. Prima di scrivere verifica revisione, impronte, alias e fonti protette. Conserva ID e storico, prova il ripristino selettivo e verifica il risultato rileggendolo.
- Niente nominativi nel registro o nei report condivisi. Escludi da Git registro, vista, piani privati, criteri locali, prove e dati personali o operativi. Conserva `recovery/accepted/` e lo storico originale.
- Riusa logica e prove salvate. Niente nuovi OCR o letture AI senza mandato. Escludi dai riesami e dai campioni le chiavi di `recovery/accepted/pages.csv` (SHA del PDF e pagina, alias inclusi), salvo il sottoinsieme espressamente autorizzato.
- Prima di aggiungere una timbratura, dimostrane l’assenza anche sui riferimenti equivalenti. Correggi per ID solo se il valore precedente coincide. Una prova parziale non certifica l’intera pagina.
- Separa fedeltà della trascrizione, stato READY, abbinamento e consegna. Conserva le timbrature valide anche da REVIEW e le spaiate. Non inventare coppie. Pubblica solo nel perimetro autorizzato, verificando destinatari, file e ricevuta.

## Revisioni e criteri

- Ogni lettura AI effettiva va registrata, anche con zero eventi. Una lettura integrale riuscita conferma la copertura anche con gap. Distingui letture parziali, fallimenti e integrazione verificata.
- Il writer tratta subito una pagina alla volta, integra le variazioni dimostrate e rilegge il risultato. Isola i conflitti reali senza bloccare le altre pagine.
- Cerca il beneficio concreto. Registra gli errori rari e valuta gravità, frequenza e costo delle verifiche inutili. Correggi il singolo caso quando basta. Generalizza un criterio solo se migliora i risultati su pagine indipendenti, misurando anche gli errori che lascerebbe passare.
