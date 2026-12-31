# Nursind · regole per orchestratori, sessioni e agenti

## Prima di partire

1. Leggi `runs/PROBLEMI.md` nella cartella operativa condivisa. È l’unico elenco di incarichi, risultati e problemi. Se manca, chiedi il percorso al coordinatore. Non crearne una copia. Il coordinatore indicato nel registro è l’orchestratore di riferimento.
2. Controlla chi sta lavorando, revisione, prove salvate e vincoli. Segnala ipotesi deboli o dati contrari. Non ripetere verifiche concluse senza nuove evidenze.
3. L’orchestratore assegna un responsabile per ID e concorda perimetro, risultato atteso, criteri di verifica e scritture consentite. Nessun tetto numerico alle sessioni. Parallelizza solo incarichi autorizzati e indipendenti, compatibilmente con le risorse disponibili. Una priorità in elenco non autorizza l’avvio.

## Comunicazione e chiusura

- Invia direttamente all’orchestratore problemi reali e risultati, anche a saldo zero. Indica **ID, stato, revisione, variazioni, prova e prossimo passo**. Distingui simulazione, applicazione e consegna. Continua le parti indipendenti.
- Il coordinatore acquisisce il mutex Windows `Local\NursindRecoveryRegisterV1`, rilegge il registro, aggiorna la riga per ID e salva in modo atomico. Libera il mutex anche in caso di errore.
- Segna responsabile e ora alla presa in carico. Un caso parziale, bloccato o rinviato resta aperto. Alla fine dell’incarico torna al coordinatore. Chiudi solo con esito verificato e riferimento alla prova.

## Dati e percorsi

- **Un solo writer** per `runs/.workspace.sqlite`, assegnato dal coordinatore. Nessuna copia del DB. Prima di scrivere verifica revisione, impronte, alias e fonti protette. Conserva ID e storico, prova il ripristino selettivo e verifica il risultato rileggendolo.
- Usa `runs/<nome>/` per i conteggi e `runs/diagnostics/<attività>/` per le prove necessarie. Sostituisci i riepiloghi superati. Rimuovi i tuoi file temporanei. Conserva originali, ricevute e dati di ripristino. Niente nominativi nel registro o dati operativi in Git.
- Riusa logica e prove salvate. Niente nuovi OCR o letture AI senza mandato. Escludi dai riesami e dai campioni le pagine di `runs/diagnostics/saved-coverage/accepted/pages.csv` per SHA del PDF e pagina, alias inclusi.
- Prima di aggiungere una timbratura, dimostrane l’assenza anche sui riferimenti equivalenti. Correggi per ID solo se il valore precedente coincide. Una prova parziale non certifica l’intera pagina.
- Separa fedeltà della trascrizione, stato READY, abbinamento e consegna. Conserva le timbrature valide anche da REVIEW e le spaiate. Non inventare coppie. Pubblica solo nel perimetro autorizzato, verificando destinatari, file e ricevuta.
