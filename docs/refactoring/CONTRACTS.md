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

### C3.1 · Rilevanza prima dei gap semantici

Classifica la pagina prima di verificare periodo e altri requisiti delle presenze. Una singola timbratura riconosciuta è condizione sufficiente per ATTENDANCE, anche senza periodo, data risolta o riga giornaliera associata. In alternativa, righe giornaliere riconosciute (anche senza eventi o candidati, con assenze o celle vuote) oppure movimenti datati determinano ATTENDANCE: i criteri sono in OR, non in AND. Candidati credibili non ancora riconosciuti impediscono l'esclusione; se la rilevanza resta incerta, conserva UNKNOWN e la review. Intestazioni, parole chiave e periodo da soli non provano rilevanza. Con estrazione affidabile e assenza accertata di righe giornaliere, movimenti e segnali credibili, classifica NON_ATTENDANCE. Con estrazione insufficiente o struttura giornaliera sospetta non interpretata, classifica UNKNOWN e conserva la review. Non confondere assenza di righe riconosciute con assenza effettiva.

NON_ATTENDANCE non genera MISSING_PERIOD né altri gap semantici non applicabili; non chiuderli artificialmente tramite strategie. ATTENDANCE senza periodo genera il gap se necessario alla risoluzione delle date. UNKNOWN conserva i gap diagnostici pertinenti. Registra evidenze, motivazione e versione della classificazione. Regola indipendente dal lotto. NON_ATTENDANCE senza altri gap applicabili deriva EXCLUDED; UNKNOWN non viene esclusa automaticamente.

Verifica su La Spezia le pagine senza periodo/eventi, includendo controlli positivi con righe senza timbrature, movimenti datati, singola timbratura senza periodo né riga giornaliera, righe malformate e OCR insufficiente. Confronta eventi, esclusioni e review prima/dopo; nessuna perdita di eventi validi. Mantieni la parità della migrazione S3 separata dal cambio semantico; applica il nuovo criterio mediante riparsing selettivo/versionato, riusando Extract/OCR compatibili e conservando le correzioni compatibili. Non alterare retroattivamente Parsed importato senza una nuova revisione.

## C4 · Composizione e proiezioni

Il profilo identifica strategie ordinate, versioni, parametri e sorgenti abilitate. Componi su Parsed senza mutarlo. Mantieni distinte classificazione documentale, tipologia pagina, stato funzionale e decisione manuale. Le strategie riconciliano i gap. Il filtro UI non chiude gap. Le anteprime non modificano il profilo di produzione. La selezione di consegna continua a usare le regole di delivery condivise.

## C5 · Query e review

Una query comprende blocco, lotti, vista, profilo, filtri, ordinamento e revisione. OR tra valori dello stesso filtro, AND fra filtri. Ordine stabile con spareggio lotto e page_ref. Lista, griglia, conteggi, navigazione ed esportazione usano la stessa selezione prima della paginazione. Una revisione cambiata richiede nuova anteprima prima di scrivere. Le operazioni massive riportano accettazioni e rifiuti per pagina.

La fixture condivisa di S4–S6 comprende quattro pagine REVIEW_REQUIRED di tipo events_table, unknown, cover e summary, più una PARTIAL già READY. La lista completa ne mostra cinque, il filtro funzionale quattro, la policy AI predefinita due, il filtro cover una. Aggiungi un duplicato fisico in un altro lotto e verifica che il pacchetto preservi entrambe le assegnazioni. Mantieni separati candidati logici, assegnazioni valide, pagine fisiche uniche ed errori.

I simboli Workspace sono `pages` per l'anteprima indicizzata e `prepare_page_selection` per l'espansione vincolata alla revisione. Entrambi accettano lo stesso `Profile`. Il risultato contiene i riferimenti di assegnazione e le identità fisiche disponibili per il passaggio a S5. L'esempio e i filtri condivisi con Explorer sono descritti in [S4](S4.md#api-workspace). La [fixture C5](../../tests/test_s4_selection.py) verifica i cinque casi e il duplicato fra lotti.

## C6 · Delivery

Blocca la revisione del gruppo e il profilo operativo per tutta l’elaborazione. Registra impronte di inventario, PDF, output OCR e Parsed, versioni effettive anche miste, correzioni attive, strategie ordinate, filtro, regola di conteggio e configurazione rilevante. Le identità devono essere stabili rispetto a data di esecuzione e modifiche di altri gruppi. Un’impronta permette il confronto. Per una riproduzione esatta servono anche input e versioni recuperabili.

`Workspace.compose(lot)` espone `composition.identity` insieme alla sequenza delle strategie e ai parametri del profilo di produzione. `group_identity` di Delivery mantiene le verifiche di completezza e le impronte aggiuntive per il gruppo.

## Follow-up diagnostici e review

Estensione C5: [D4](REVIEW_DIAGNOSTICS.md#d4--query-e-raggruppamento-s4s6) definisce group_by, aggregazioni filtrate, identità stabili e selezione massiva. C3/C4: [D1–D3](REVIEW_DIAGNOSTICS.md) definiscono follow-up diagnostici e vincoli di prova, versionamento e riconciliazione.
