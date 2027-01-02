# Prova di pagina amministrativa senza timbrature

I moduli in `core.workspace` verificano in memoria un modello di riepilogo mensile delle assenze. L'esito riguarda esclusivamente la presenza di timbrature sul foglio indicato. La correttezza dei saldi contabili, le altre pagine e il conteggio dei turni restano fuori dalla prova.

## Preparare la selezione

L'operatore deve già disporre di un mandato puntuale, di una revisione stabile e di un elenco completo di esclusioni verificato sugli indici di provenienza. Prima di aprire un documento verificare singolarmente SHA-256, pagina fisica da uno, riferimento univoco, identità, lotto e origine nativa. Escludere archivio, revisioni sull'intero PDF, riserve, pagine protette e blind, interventi attivi o inattivi, storia incerta, eventi e anomalie. Eseguire i controlli sui metadati prima di caricare i layout. I controlli esterni usano solo layout salvati di PDF disgiunti, senza aprirne gli originali.

Preparare due mappe da chiave fisica `sha256-pagina` a impronta del layout, una per le candidate e una per i controlli. Confrontare gli insiemi e i sigilli con le selezioni autorizzate. La funzione `administrative_zero_proof.scope_pin` vincola revisione, popolazione, mappe ed esclusioni. I sigilli rilevano variazioni rispetto a una base fidata. Il calcolo di un nuovo sigillo su un elenco diverso richiede la qualifica della nuova selezione.

## Verificare l'intera superficie

`administrative_surface.inspect_batch` richiede i soli layout candidati, la mappa `authorized`, il suo `fingerprint` come `scope_pin` e una funzione `read_pdf(key)` che restituisce i byte locali già qualificati. Il chiamante verifica i riferimenti di raccolta ed estrazione e rifiuta percorsi estranei. `inspect_surface` offre lo stesso controllo su una chiave esplicita. Per ogni documento si confronta il digest e si accede soltanto alla pagina autorizzata.

MuPDF verifica la cornice, gli oggetti, il testo nero visibile e l'ancoraggio univoco dei glifi alla parola salvata, con tolleranza 0,05 punti sul centro. Le parole devono coincidere in ordine orizzontale. Sono ammessi solo sfondi bianchi e righe nere orizzontali larghe almeno metà pagina e spesse al massimo 1,2 punti. PDFium lavora su una copia dei byte in memoria. A 144 dpi confronta l'intera pagina con le versioni senza testo e senza tratti grafici. Richiede inchiostro per ogni glifo, nessuna copertura, tutte le differenze entro i riquadri delle parole estesi di 1,5 punti e nessun tratto residuo inspiegato. Le ricevute includono chiave, impronta di layout, conteggi e impronte delle tre immagini. Restano i limiti di risoluzione e di sovrapposizione perfetta dei tratti.

## Verificare le celle e il contesto

`administrative_zero.statement` controlla ogni parola su stampa monospaziata. Richiede identità, periodo stampato valido, data e ora di stampa, numero del foglio, reperibilità e pasti a zero, intestazioni complete, codici univoci e tutte le righe fino alla firma e al piè di pagina. Il mese deriva solo dalla stampa. Qualsiasi differenza con il contesto registrato sospende la pagina.

Le due varianti hanno otto o dieci righe di saldo, rispettivamente senza o con la colonna Ferie Extra. I numeri ammessi nelle colonne sono interi stampati con una cifra decimale zero allineati al bordo destro previsto. Le competenze totali meno il fruito dell'anno corrente devono dare il residuo. Il fruito dell'anno precedente è limitato dal corrispondente residuo. Il fruito del mese è limitato dalla somma dei due utilizzi. Il residuo parziale coincide con il residuo o è zero con la competenza parziale vuota. La colonna extra, se presente, è a zero. Questi controlli distinguono i ruoli delle cifre. Due valori mensili diversi possono soddisfare le stesse relazioni. La prova del valore stampato richiede sempre la corrispondenza con i glifi.

`administrative_zero_proof.replay` riceve una connessione SQLite in sola lettura con `query_only` attivo, gli ingressi descritti sopra, `expected_scope`, le ricevute e `expected_receipts`, impronta dell'intera mappa delle ricevute. Controlla in apertura e chiusura revisione, riferimenti, proiezioni, esclusioni e sigilli. Per ciascuna sequenza completa di codici, etichette e coordinate servono almeno due altri PDF e due ulteriori identità. Il requisito si applica anche a ogni competenza parziale vuota con competenza totale positiva, nella stessa riga e con la stessa relazione fra residui.

Il risultato in memoria contiene le chiavi verificate in `matched`, i conteggi delle sospensioni in `held`, l'impronta delle chiavi e quella dell'intero riscontro. Un errore di provenienza interrompe la prova. Verificare i conteggi e i sigilli prima di un'eventuale adozione separata. Il percorso lascia invariati i controlli nativi con inventario positivo, gli archivi e gli stati operativi.

## Importi in euro

Per la variante a dieci righe con indennità di presenza usare `euro=True` sia in `scope_pin` sia in `replay`. Lo stesso parametro booleano vale per le funzioni di verifica `control` e `statement`. Il valore predefinito conserva la selezione iniziale e i relativi sigilli.

La riga aggiuntiva deve avere l'intera dicitura `B - TURNI H24 (EURO n,nn) =` e un unico risultato positivo con una o due cifre intere e due decimali separati da un punto. Le otto parole devono occupare le coordinate della stampa. È ammessa anche una sola cifra nella casella dei buoni pasto. Restano obbligatori i controlli di tutto il foglio e almeno altri due PDF di due persone diverse dalla persona esaminata con la stessa tariffa e importi incompatibili con un orario.

Il campo `currency` distingue tre livelli di riscontro. `outside_clock` indica un risultato incompatibile con un orario, `repeated` un importo compatibile con un orario ripetuto nella stessa posizione in almeno due PDF di altre due persone e `unit_and_position` un importo compatibile riconosciuto dalla dicitura completa, dalla posizione e dai controlli esterni. La ripetizione del valore è un dato descrittivo. Mancanza dell'unità, del segno di uguaglianza, dell'allineamento o dei due riscontri esterni impediscono l'attestazione anche per un importo ripetuto. La prova identifica il ruolo del campo. Il calcolo dell'indennità e il numero di turni restano da verificare separatamente.

## Permessi espressi in ore

Per la matrice di nove righe senza Ferie Extra, attivare `leave_hours=True` in `scope_pin` e `replay`, oppure in `statement` e `control` per i singoli controlli. Tenere separate le candidate con e senza importo, usando rispettivamente `euro=True` ed `euro=False`. In entrambi i gruppi la casella dei buoni pasto può contenere una sola cifra nella posizione prevista. Fissare prima della prova un gruppo di controlli esclusivi con PDF disgiunti dalle candidate di entrambi i gruppi. Mantenere queste pagine nel solo ruolo di controllo anche nelle verifiche successive.

La settima riga deve contenere il codice, la dicitura completa del permesso retribuito, il riferimento all'articolo e il numero di ore. Le sette durate in formato `HH:MM` devono occupare esattamente le rispettive colonne sulla stessa linea. Le competenze totale e parziale coincidono con le ore stampate, il fruito dell'anno precedente è zero e il fruito del mese è compreso fra zero e il fruito dell'anno corrente. Entrambi i residui corrispondono alla differenza fra totale e fruito corrente. Anche codice, articolo e ore dichiarate fanno parte della firma confrontata su altre identità.

Una durata può avere l'aspetto di un'ora di transito. La prova ne stabilisce la funzione mediante intestazioni, posizione, saldi, confronto con gli altri moduli e riscontro integrale della superficie. Più valori del fruito mensile possono soddisfare i limiti. L'impronta del layout e i glifi vincolano il valore effettivamente stampato.

## Due indennità consecutive

Per una matrice di nove righe con due voci in euro usare insieme `euro=True`, `leave_hours=True` e `second_currency=True` in `statement`, `scope_pin` e `replay`. Occorrono tre mappe disgiunte per PDF. `candidates` raccoglie i fogli da verificare, `controls` i testimoni della matrice e della voce B, `currency_controls` i testimoni della testata con entrambe le voci. I testimoni di testata sono vincolati allo stesso sigillo di selezione e alle stesse esclusioni. Restano fuori dalle attestazioni.

La testata deve riportare in ordine la voce B, la voce C e la reperibilità a zero. La voce C richiede due parole in lettere maiuscole, di sette e nove caratteri, seguite dalla dicitura `(EURO n.nn) =` e da un solo importo positivo con due decimali. Ogni parola occupa la posizione prevista. `currency_control` esamina l'identità, il periodo stampato e questa testata. `replay` richiede la stessa coppia di diciture complete, tariffe e posizioni su almeno due altri PDF di due persone diverse dalla persona esaminata. Su ciascuno dei due riscontri entrambi gli importi devono essere incompatibili con un orario. La sola verifica sintattica di `statement` non basta.

Il risultato distingue `currency` per B e `second_currency` per C con gli stessi livelli di riscontro. Un importo diverso nella stessa casella può avere il medesimo ruolo. Ogni cambiamento del layout invalida il confronto con le ricevute di superficie precedenti.

## Indennità con numero di turni

Per i fogli con sei righe di saldo e un'eventuale settima riga di permesso in ore usare `administrative_allowances` e `administrative_allowance_proof`. Si applicano gli stessi vincoli preliminari, di superficie, periodo, identità, stampa e inventario a zero. La colonna Ferie Extra deve essere presente e a zero in tutte le righe. Sono ammessi fino a due caratteri numerici per i buoni pasto nella casella dedicata, con quantità massima 31.

La prima voce richiede l'intestazione delle indennità di presenza, la forma `nT - n TURNI =` con due cifre singole identiche e un unico risultato positivo con due decimali. L'eventuale seconda voce, in un'altra posizione, deve ripetere lo stesso risultato. La sola lettera E ammessa occupa la posizione della congiunzione all'interno della descrizione completa della seconda voce. Il codice tra parentesi deve essere incompatibile con un orario compatto.

Preparare tre mappe di layout con un solo riferimento per PDF. `candidates` raccoglie i fogli interi. `grid_controls` raccoglie i testimoni della matrice e delle celle parziali. `header_controls` raccoglie i testimoni di entrambe le voci con risultati identici fra loro sullo stesso foglio. Per ogni candidata occorrono i seguenti riscontri.

- Almeno due altri PDF di altre due persone per la matrice e per ciascuna competenza parziale vuota, nelle medesime condizioni di saldo.
- Almeno due altri PDF di altre due persone con le due voci e il risultato incompatibile con un orario su entrambe.
- Per un risultato che potrebbe indicare anche un orario, almeno due ulteriori PDF di altre due persone che lo ripetano in entrambe le posizioni.

I testimoni di testata devono concordare fra loro sulle due diciture complete e sulle coordinate. Ogni dicitura presente sulla candidata deve coincidere con quella dei testimoni. `scope_pin` e `replay` del modulo dedicato vincolano le tre mappe alla popolazione e alle esclusioni. Anche qui `replay` richiede una ricevuta di superficie per ogni candidata e controlla la revisione all'inizio e alla fine. Un risultato positivo prova la funzione del campo ai fini dell'assenza di timbrature. L'unità monetaria, il valore spettante e i turni effettivi restano fuori dalla prova.

## Tre indennità consecutive

Per una testata con tre voci usare `triple=True` in `statement`, `header_control`, `scope_pin` e `replay`. Il sigillo di selezione distingue questa modalità. La terza voce deve trovarsi subito prima della reperibilità, sulla riga di ordinata 112 in millesimi di pagina. Richiede undici parole nelle posizioni previste, la sigla `IND.`, il riferimento ad articolo e comma, il segno di uguaglianza e lo stesso risultato già stampato in entrambe le voci precedenti.

Le tre cifre comprese fra `ART.` e `C.n` potrebbero essere lette come un orario compatto. Il confronto comprende il numero, il comma, tutte le parole delle tre descrizioni e le loro posizioni. Le prove esterne su importi incompatibili con orari e sulle ripetizioni esatte di importi compatibili si applicano alla terna completa. Rimangono obbligatorie le verifiche di saldo, periodo, inventario, superficie e disgiunzione dei testimoni. Il campo `triple` negli esiti positivi identifica i fogli verificati in questa modalità.

## Straordinario in pagamento

Per una o due indennità seguite da una sola riga di straordinario usare `bands=True` in `statement`, `scope_pin` e `replay`. Alla selezione si aggiunge `band_controls`, una mappa separata di testimoni della fascia. Ogni PDF può comparire una sola volta fra tutte le mappe. Le verifiche di testata, griglia e superficie restano obbligatorie. La modalità con tre indennità richiede una verifica distinta.

La riga deve trovarsi fra le due intestazioni complete di presenza per fasce e di ore da liquidare o recuperare. La lettera P e la dicitura dello straordinario in pagamento occupano quattro posizioni fisse. Le otto durate `HH:MM` seguono sulla stessa linea. Le quattro durate di presenza, di cui almeno una positiva, devono corrispondere una per una alle quattro durate liquidate.

`band_control` richiede un solo ruolo per ogni testimone. Per ciascun ruolo occorrono almeno due altri PDF di due persone diverse da quella della candidata.

- Il ruolo `long` richiede almeno una durata superiore a 24 ore.
- Il ruolo `distinct` richiede quattro durate positive diverse fra loro, con somma superiore a 24 ore.

Il primo controllo distingue una durata da un'ora di transito. Il secondo rende verificabile la corrispondenza delle quattro colonne anche quando gli zeri della candidata nascondono un eventuale scambio. Un cambiamento simultaneo dello stesso valore in entrambe le posizioni può conservare la relazione. L'impronta e il riscontro dei glifi fissano le cifre stampate. La prova riguarda l'assenza di timbrature e lascia fuori la correttezza degli importi.

## Competenza espressa in giorni

Usare `day_credit=True` in `grid_control`, `statement`, `scope_pin` e `replay` quando la prima riga della matrice indica una competenza giornaliera seguita dalle sei righe ordinarie. La modalità è disponibile per una o due indennità, anche in presenza della singola riga di straordinario verificata con `bands=True`.

La prima riga richiede quindici parole allineate nelle rispettive colonne. Il codice alfanumerico è una sola parola con sei cifre interne e una G finale. Il numero di tre cifre subito dopo la lettera iniziale deve coincidere con il numero stampato nel riferimento di legge adiacente. Il riferimento riporta anche un anno al massimo pari a quello del periodo e l'unità in giorni.

Il fruito del mese, la competenza totale, il fruito dell'anno corrente e la competenza parziale coincidono e sono positivi. Le altre cinque quantità sono a zero. La firma della matrice comprende la prima riga per intero, con il codice, il riferimento, le coordinate e i nove valori. Servono almeno due altri PDF di altre due persone con la stessa firma e i controlli previsti sulle celle parziali delle sei righe successive. Le cifre interne al codice, anche quando leggibili come orario compatto, sono vincolate alla parola intera e a tutti questi riscontri.

## Collaudo

Da radice, con ambiente virtuale e `src` nel percorso dei moduli, eseguire `python -B -m pytest -p no:cacheprovider tests/test_administrative_zero.py tests/test_administrative_allowances.py`. I test usano documenti, inventari e database sintetici in memoria. Il progresso delle operazioni è visibile a livello INFO tramite il gestore condiviso.
