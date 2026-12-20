# Contratti condivisi

Proposte di comportamento per le sette sessioni. I nomi nuovi sono indicativi. Riusa le API equivalenti disponibili al momento dell’implementazione.

## C0 · Regole comuni

Identità logica della pagina = lotto + page_ref. Identità fisica = SHA-256 del PDF + numero di pagina a partire da 1. Conserva entrambe. Una copia fisica può servire più assegnazioni. Nessun dato personale nei log o nei commit. Rispetta AGENTS.md per progresso INFO, heartbeat, errori, stdout conciso, JSON esplicito, test, commit e push. Verifica sempre anche la ripetizione della stessa operazione.

## C1 · Ripresa e invalidazione

La chiave di lavoro comprende lotto, step e unità stabile. Tieni separati identità dell’input, versione logica, configurazione rilevante e tentativo. Resume predefinito interroga solo il lavoro pendente tramite indice. Recupera RUNNING solo dopo aver acquisito il lock del relativo coordinatore. Distingui interruzioni, errori ritentabili e definitivi. Nessun ciclo infinito.

Con SQLite registra risultato e completamento nella stessa transazione. Per file esterni scrivi e verifica prima della conferma DB. Dopo un crash riusa il file valido o rigenera la sola unità. Verify controlla anche i completati. Refresh aggiorna le sorgenti. Un cambio di worker non invalida l’OCR. Una strategia nuova non invalida Parse. Una fonte mutata invalida il ramo interessato. Se il lotto è incompleto, segnala la condizione e impedisci la consegna di dati misti.

## C2 · Inventario e PDF

S2 espone al parser documenti inclusi con lotto, file_id, revisione, identità del contenuto, riferimento al risultato Extract, pagine e versione OCR effettiva. Registra separatamente esclusioni ed errori. I consumatori ottengono il PDF per identità verificata. Un percorso fornito dal client non autorizza la lettura. Per ZIP conserva archivio, revisione e membro. Un hash diverso blocca l’abbinamento. Tutte le copie mantengono le proprie assegnazioni.

## C3 · Parsed

Le tabelle esistenti documents, pages, parsed_entities e parsed_gaps rappresentano il risultato originale. Conserva ordini, riferimenti, evidenze, ancore, qualità, provenienza e versione. La revisione del lotto identifica gli input attivi. Una correzione resta applicabile soltanto se pagina, revisione e sorgente sono compatibili. Conserva quelle scollegate in detached_sources. Una migrazione ripetuta non duplica fonti o timbrature.

## C4 · Composizione e proiezioni

Il profilo identifica strategie ordinate, versioni, parametri e sorgenti abilitate. Componi su Parsed senza mutarlo. Mantieni distinte classificazione documentale, tipologia pagina, stato funzionale e decisione manuale. Le strategie riconciliano i gap. Il filtro UI non chiude gap. Le anteprime non modificano il profilo di produzione. La selezione di consegna continua a usare le regole di delivery condivise.

## C5 · Query e review

Una query comprende blocco, lotti, vista, profilo, filtri, ordinamento e revisione. OR tra valori dello stesso filtro, AND fra filtri. Ordine stabile con spareggio lotto e page_ref. Lista, griglia, conteggi, navigazione ed esportazione usano la stessa selezione prima della paginazione. Una revisione cambiata richiede nuova anteprima prima di scrivere. Le operazioni massive riportano accettazioni e rifiuti per pagina.

La fixture condivisa di S4–S6 comprende quattro pagine REVIEW_REQUIRED di tipo events_table, unknown, cover e summary, più una PARTIAL già READY. La lista completa ne mostra cinque, il filtro funzionale quattro, la policy AI predefinita due, il filtro cover una. Aggiungi un duplicato fisico in un altro lotto e verifica che il pacchetto preservi entrambe le assegnazioni. Mantieni separati candidati logici, assegnazioni valide, pagine fisiche uniche ed errori.

## C6 · Delivery

Blocca la revisione del gruppo e il profilo operativo per tutta l’elaborazione. Registra impronte di inventario, PDF, output OCR e Parsed, versioni effettive anche miste, correzioni attive, strategie ordinate, filtro, regola di conteggio e configurazione rilevante. Le identità devono essere stabili rispetto a data di esecuzione e modifiche di altri gruppi. Un’impronta permette il confronto. Per una riproduzione esatta servono anche input e versioni recuperabili.
