# Copertura delle timbrature Effective

La metrica operativa confronta ogni osservazione event della revisione AI diretta
salvata nella pagina con una entità READY finale per la stessa chiave documentale
(data, ora, verso). Non usa le lacune del parser, le coordinate o l'associazione
alla riga come criterio di copertura. Una decisione confirmed/added non basta
se la chiave manca dalle entità finali. Le osservazioni uguali possono essere
rappresentate dallo stesso evento; il report separa anche chiavi uniche e
duplicati. Le integrazioni storiche già materializzate possono essere testimoni
READY, ma le loro letture grezze non entrano nel denominatore di questa
diagnostica delle revisioni AI dirette.

La percentuale è la rappresentazione delle osservazioni disponibili, non la
completezza certificata del PDF. Le pagine non revisionate, errori, parziali e
troncamenti sono distinti; senza osservazioni la percentuale è null. Le date derivate usano le risoluzioni conservate al merge; per le vecchie generazioni si usa la regola del periodo originale. Il report distingue
periodo assente/ambiguo, giorno o verso mancante, conflitto e chiave non presente,
e conta separatamente gli attributi mancanti anche quando coesistono.

## Diagnostica senza pubblicazione

    python src/scripts/event_coverage.py --run "runs/Blocco 2-input"
    python src/scripts/event_coverage.py --run "runs/Blocco 2-input" --lot CATANZARO BENEVENTO --json

Report dettagliato per pagina e osservazioni non recuperate in
runs/<run>/diagnostics/event_coverage.json; --out permette un'altra destinazione
esterna agli artifacts. Lo stdout JSON contiene totali, lotti e percorso report.
Si leggono solo manifest attivi, report con checksum e documenti canonici.
Non vengono modificati eventi, integrazioni, lacune, generazioni o consegne.

## Recupero e consegna

Merge ai-review-v4 / algoritmo 18 tenta il recupero dei soli attributi di data irrisolti mediante date complete osservate, date stampate nelle righe, intestazioni riconosciute e coerenza dei giorni della settimana. Una riga fisica univoca consente di completare anche il giorno. Un periodo unico richiede evidenza documentale, non una semplice ipotesi o un mese del file vicino. Il periodo di pagine adiacenti si usa solo se entrambe le pagine consecutive dello stesso documento/dipendente attestano lo stesso mese e tutti i giorni AI della pagina corrente sono corroborati da almeno cinque giorni della settimana coerenti. Per i movement_list, due movimenti datati immediatamente adiacenti e ordinati fisicamente possono delimitare un unico giorno mancante, anche a cavallo di due pagine consecutive dello stesso documento. Il metodo e i testimoni sono registrati; se entrambe le date restano possibili non viene aggiunta alcuna timbratura. Vedi [recupero date adiacenti](adjacent_date_recovery.md). Una semplice successione non corroborata o una data di stampa non è sufficiente. Le risoluzioni sono registrate senza alterare le osservazioni originarie.

La consegna e il Gap Summary condividono la stessa selezione: osservazioni non rappresentate, review incomplete o mancanti su pagine problematiche, errori di estrazione/sorgente. I gap del parser dopo una review AI ok con tutte le osservazioni rappresentate non sono lavoro residuo. Una spunta manuale non cancella le osservazioni non recuperate. Il campo storico delivery.gaps conta le segnalazioni operative (non necessariamente timbrature); event_coverage.not_recovered conta le osservazioni. Explorer mostra la copertura per pagina e usa i motivi reali nelle nuove pubblicazioni. Nessun OCR, parsing o chiamata AI.

Le associazioni delle date recuperate non correggono eventi esistenti solo perché hanno lo stesso orario o giorno numerico in un altro mese: conferma esatta o evidenza spaziale, altrimenti nuova entità. Le identità degli eventi precedentemente materializzati restano nello stesso namespace.

Nel dettaglio Effective, il selettore **Mostra → Solo lacune della consegna** visualizza gli ID dei gap selezionati e gli indici delle osservazioni residue restituiti dalla politica comune. Gli errori tecnici senza posizione appaiono nel pannello senza box inventate. È il filtro predefinito entrando da Lavoro residuo (consegna); le altre viste restano consultabili.

## Priorità operative (residual-v3)

La severità di un'osservazione AI dipende dalla presenza della chiave completa
in Effective, non dall'azione storica del merge. Ogni occorrenza non rappresentata
è critica; revisione incompleta è alta; errori di estrazione o sorgente sono
critici. Gli avvisi di posizione sono informativi. Il backend fornisce la stessa
priorità in tutte le viste dell'Inspector. `delivery_priorities` nel Gap Summary
conta le segnalazioni operative selezionate, separatamente da `priorities`
(lacune semantiche OPEN). L'ammissione in consegna non cambia: solo categoria
MISSING_EVENT per gap non revisionati, oltre a osservazioni residue, stato di
revisione e problemi tecnici. L'ammissione iniziale alla review non cambia.

### Visualizzazione pagina

Le viste sono Originale, Estrazione Euristica (Parsed) e Integrate (Effective).
Le checkbox gerarchiche controllano insieme elenco e overlay; le timbrature
sono contate una sola volta in base alla provenienza semantica finale
(data, ora, verso: manuale prevale su AI; una conferma non è una modifica).
Il confronto di pagina usa le occorrenze READY per timestamp e verso. Il
confronto con le consegne effettivamente pubblicate legge copertura_file.csv e
lacune_file.csv associando lotto e ID sorgente, mostra i totali documentali e
l'inclusione della pagina nelle lacune, senza fingere un confronto di singole
timbrature che i CSV di consegna non contengono. Più cartelle di consegna sono
mostrate separatamente; nessuna viene scelta implicitamente.


### Priorità e filtro operativo (residual-v4)

Un gap euristico MISSING_EVENT resta OPEN per audit, ma se la pagina ha una
revisione AI completa o un riscontro manuale perde la priorità critica
(media); se la revisione AI è incompleta diventa alta. Le osservazioni AI
non rappresentate restano critiche. Le regole di ammissione in consegna non
cambiano. Le priorità semantiche del Gap Summary e del dettaglio usano la
stessa classificazione. Il pulsante Solo lacune della consegna, nel gruppo
checkbox Problematiche / Lacune, seleziona le priorità effettivamente
presenti e i soli elementi inclusi. Una modifica manuale delle checkbox
torna alla selezione libera; il menu Mostra è rimosso.

### Inserimento manuale del periodo mancante

Explorer consente di impostare solo mese e anno di una pagina senza calendario
stabilito, con un gap di periodo oppure osservazioni AI bloccate da missing_period.
Il server rifiuta periodi preesistenti (anche osservati dall'AI), date già note,
identità sorgente non verificabile e qualsiasi periodo manuale già registrato.
Il dato entra nello storico canonico delle integrazioni, non negli input AI o Parsed.
Le pagine in attesa restano navigabili solo se le uniche modifiche non pubblicate
sono aggiunte di periodo legate alla stessa generazione. Effective rimane stale
per i consumatori ordinari. Si applicano insieme con Merge del lotto. Le date
ricostruite dai giorni AI conservano provenienza manuale sull'attributo data;
ore e versi restano AI. Giorni, versi mancanti o date invalide non si inventano.
La data manuale non sovrascrive eventi READY. Non occorre OCR o nuovo parsing.

Nel dettaglio della pagina, **Periodo della pagina** mostra sempre i mesi noti
nella vista selezionata e la provenienza delle evidenze. I periodi dedotti
esclusivamente dalle date sono esplicitamente distinti da quelli dichiarati;
più mesi non vengono ridotti a uno. Un periodo manuale in attesa di merge è
separato dal calendario pubblicato. Tooltip e lista Timbrature usano la stessa
etichetta per gli eventi READY (data documentale completa, orario, verso),
incluso il caso 24:00; nessuna data è inventata per gli eventi incompleti.

### Riepilogo blocco in Explorer

La pagina del blocco mostra dipendenti, documenti, pagine e pagine da recuperare
per ogni lotto, con totale finale. Usa `published_summary` e la stessa selezione
operativa della consegna, senza leggere come corrente un vecchio gap_summary di
blocco. L'identità dei dipendenti è circoscritta al lotto come nel Gap Summary.
I documenti con errori senza numero pagina sono indicati separatamente. Una
stima da Parsed, una pubblicazione in attesa di merge o un lotto non disponibile
sono dichiarati esplicitamente; i totali escludono i lotti non disponibili.
Il colore è un indicatore di carico (rosso: >=100 pagine oppure >=10%, ambra:
residuo minore o errori senza pagina, verde: nessun residuo, grigio: indisponibile),
non una nuova politica semantica. Il backend condivide la proiezione operativa fra riepilogo blocco e indice
pagine, con cache limitata per generazione e revisione della consegna.
L'indice pagine usa sempre l'identificativo esplicito della generazione,
anche se la richiesta non lo contiene. Se il gap_summary pubblicato non è
aggiornato, la prima lettura ricostruisce il riepilogo in memoria dai documenti;
per evitare questo costo al riavvio, usare rebuild_gap_summary.py dopo gli
aggiornamenti delle politiche. La cache non modifica gli artefatti.

### Indici persistenti Explorer (SQLite)

`artifacts/explorer/parsed.sqlite` e `effective.sqlite` sono proiezioni
rigenerabili, una per stadio, legate alla generazione e alla versione del
contratto. Non contengono i documenti canonici né sostituiscono le generations.
La pipeline li produce al termine della pubblicazione Parsed/Effective;
anche il recupero dei riepiloghi li aggiorna. Una revisione manuale cambia la
selezione operativa usando le due varianti già calcolate dalla politica comune,
senza riscrivere il database o rileggere i documenti. Gli errori di estrazione
correnti sono aggregati dalla stessa logica di consegna.

Per popolare gli indici dei lotti esistenti, senza ripubblicare artefatti:

    python src/scripts/rebuild_explorer_index.py --run "runs/Blocco 2-input"

Si può specificare `--lot CATANZARO`, `--force` per ricostruire gli indici
correnti e `--json` per il risultato strutturato. Gli indici sono sostituiti
atomicamente; non modificare i file SQLite a mano. Il backend carica righe
compatte per lista e dashboard; le decisioni AI dettagliate sono lette solo
per la pagina aperta. Per generazioni storiche o non ancora indicizzate rimane
la lettura delle proiezioni precedenti: eseguire il recupero per evitare la
ricostruzione dei riepiloghi a partire dai documenti. Nessun OCR, parsing o
merge è necessario per il backfill.
