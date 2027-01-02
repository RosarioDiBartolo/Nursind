# Verifica dei fogli di autorizzazione

La verifica di base riguarda i moduli a otto righe privi di movimenti. Una verifica opzionale copre da una a tre righe contabili aggiuntive. Il risultato attesta l’assenza di timbrature sulla singola pagina. Non determina la validità amministrativa della liquidazione e non aggiorna lo stato operativo.

## Selezione

Prima di leggere il documento fissare la revisione del Workspace e gli indici di provenienza. La chiave fisica è lo SHA-256 del contenitore seguito da un trattino e dal numero di pagina a partire da uno. Verificare che ogni chiave abbia un solo riferimento e che appartenga al mandato autorizzato. Escludere archivio, revisioni sull’intero PDF, riserve, blind, fonti anche inattive, interventi, storia non separabile, eventi, segnali residui e altri veti applicabili.

Tenere disgiunte candidate e testimoni per documento e identità. Un controllo riservato alla testata può sostenere un campo di quella testata. Per confermare l’intero modulo occorrono almeno due altri PDF e due ulteriori identità con schema completo e numero stampato coincidente con la pagina fisica.

In `core.workspace.administrative_authorization_proof`, la funzione `scope_pin` vincola la revisione, le chiavi della popolazione ammessa, le mappe `candidates` e `controls` da chiave a impronta del layout, il sottoinsieme `header_only` dei controlli, le chiavi escluse e gli SHA dei PDF sotto revisione. Conservare il sigillo per il confronto indipendente prima e dopo il calcolo.

## Prova documentale

La funzione `administrative_authorization.authorization` ricostruisce le righe dai riquadri delle parole. Verifica le dimensioni dei caratteri, gli allineamenti, le posizioni in millesimi di pagina e la presenza di ogni dicitura. Esige data e ora di stampa valide, intestazione completa e mese esplicito, coerente con entrambi i riferimenti di periodo del Workspace. Il mese deriva dalla pagina. Il numero di badge deve comparire sotto la sua etichetta e rispettare una corrispondenza biunivoca con l’identità nel campione.

La cifra in alto a destra appartiene alla riga di stampa. Se differisce dal numero fisico deve essere il numero locale 2. Per accettarlo servono almeno due altri PDF con identità diverse in cui quel numero si trovi sia sulla seconda pagina sia su un foglio successivo, nella stessa posizione e per mesi distinti. La chiave del documento resta sempre legata al numero fisico.

Una E isolata nella descrizione dell’unità operativa deve trovarsi fra altre parole. Una cifra singola può comparire nella sede o nell’unità operativa. In entrambi i casi servono due documenti esterni di identità diverse con l’intera frase e tutte le posizioni orizzontali coincidenti. Le due righe di autorizzazione devono essere vuote negli spazi destinati alla compilazione, seguite dall’avvertenza finale. La modalità `header_only=True` limita il riscontro alle prime cinque righe dei soli testimoni assegnati a questo ruolo.

## Righe contabili opzionali

Per abilitare la verifica estesa passare sia `integer_controls` sia `carry_controls` a `scope_pin` e a `replay`. Sono ulteriori mappe da chiave fisica a impronta del layout. Tenere disgiunti per PDF e identità tutti e quattro i gruppi, comprese le candidate e le testate riservate alla verifica di base. Se si omettono entrambe le mappe, il sigillo di base e la verifica a otto righe rimangono invariati.

La modalità `balance_mode="statement"` riconosce le righe immediatamente prima del piede, partendo dal basso.

1. La riga delle quantità contiene un codice, una descrizione con percentuale e sei interi allineati. La prima, seconda e quarta cella sono nulle. Il terzo valore è positivo e coincide con la somma del quinto e del sesto.
2. Se presente, la riga delle durate ha un codice distinto e ripete la descrizione comune. Le sei celle osservano la stessa relazione in base sessanta.
3. La terza riga facoltativa contiene un codice a quattro cifre incompatibile con un orario, la descrizione e un conteggio da 1 a 31.

Servono almeno due altri PDF e due ulteriori identità per ciascuna prova. I testimoni `integer` attestano esclusivamente le due righe quantitative. Riportano nelle stesse posizioni due serie identiche di interi con almeno un valore incompatibile con HMM. I testimoni `carry` mostrano il riporto di almeno sessanta minuti sommando le due parti della durata e riportano anche la terza riga. Confrontare in ciascun gruppo l’intera sequenza di codici e diciture pertinente alla candidata. Le posizioni delle sei celle numeriche sono fisse. I due gruppi possono corroborare le sole righe contabili e restano fuori dal conteggio delle candidate.

La quadratura attesta una relazione tra le colonne. Un’inversione dei due addendi può preservarla. L’identità del contenuto dipende dai sigilli indipendenti e dalla verifica della superficie.

## Superficie e rilettura

Usare [la verifica di superficie](administrative_zero.md) soltanto sulle candidate espressamente autorizzate. Prima della lettura controllare il percorso locale, raccolta, estrazione, identità, SHA e mappa dei layout. `administrative_surface.inspect_surface` verifica il digest del contenitore e accede al solo foglio richiesto con due lettori. Conservare in memoria le ricevute valide complete e l’impronta dell’intera mappa. Registrare separatamente le cause di ogni sospensione. Un errore di provenienza blocca la procedura.

Passare a `replay` la connessione SQLite in sola lettura con `query_only`, gli argomenti di `scope_pin`, il sigillo `expected_scope`, la mappa `receipts` e la sua impronta indipendente `expected_receipts`. Restano nella popolazione anche le candidate prive di ricevuta. La funzione confronta le categorie di prova, verifica nuovamente tutti i riferimenti e restituisce in memoria le chiavi riscontrate, i conteggi delle sospensioni e le impronte di chiavi, testimoni di campo e risultato. Le ricevute richiedono un’origine fidata. Ricalcolarne le impronte su dati alterati non costituisce una verifica di superficie.

Gli esiti riguardano il perimetro sigillato. Non riutilizzare i controlli come candidate dello stesso ciclo. Per una ripresa con diverse esclusioni o nuovi documenti occorre qualificare nuovamente la selezione.
