# Nursind · Piano operativo del refactoring

A regime Scan alimenta l’inventario, Extract conserva i PDF e i risultati OCR, Parse scrive in SQLite. Workspace compone le correzioni. Explorer e review interrogano le stesse pagine. Delivery applica il filtro delle mezzanotti prima dei conteggi. Le schede descrivono il risultato da raggiungere.

## Avvio di una sessione

Copia il prompt cambiando solo la sigla. Per S6 servono entrambi i repository.

> Implementa S1 di docs/refactoring. Segui le istruzioni della repository, verifica i prerequisiti in STATUS.md, leggi la scheda S1.md e le sole sezioni richiamate di CONTRACTS.md. Esegui i test di accettazione, registra il passaggio di consegne, fai commit e push sul branch di lavoro e verifica lo SHA remoto. Segnala ciò che resta da verificare.

Ogni scheda è autonoma. Apri nuove chat senza trasferire la conversazione precedente. Segui le letture obbligatorie del repository. Per il resto parti dai simboli indicati ed estendi la ricerca solo per dipendenze concrete. Usa dati sintetici per i test e copie isolate per le verifiche di migrazione.

## Ordine e responsabilità

| Fase | Scheda | Risultato che sblocca il lavoro successivo |
|---|---|---|
| 1 | [S1](S1.md) | Checkpoint, invalidazione e API del lavoro pendente |
| 2 | [S2](S2.md) | Inventario, PDF verificati e accesso agli input del parser |
| 3 | [S3](S3.md) | Parsed in SQLite con integrazioni preservate |
| 4 | [S4](S4.md) | Composizione, indice pagine e contratto di selezione testati |
| 5 | [S5](S5.md) | Policy AI, diagnostica e pacchetti |
| 5 | [S6](S6.md) | Explorer Bulk, miniature e selezione |
| 5 | [S7](S7.md) | Delivery, integrazione finale e dismissione legacy |

S1 → S2 → S3 → S4 sono sequenziali. S2 cambia gli input che oggi Parse controlla in `semantic/input_coverage.py`. S3 sostituisce la sincronizzazione usata da Workspace. S4 stabilizza le letture condivise.

Dopo S4, S5 e S6 possono lavorare in parallelo su branch distinti. S5 implementa il servizio di review e la CLI, S6 l’adattatore HTTP e la UI. Usano lo stesso esempio di selezione fissato da S4. S7 può iniziare la sola Delivery in parallelo. Per spendere meno token in coordinamento, avvia S7 dopo S5 e S6. La sua seconda parte richiede entrambi i risultati integrati.

## Regole di passaggio

- Verifica [STATUS](STATUS.md) e la presenza dei commit richiesti nella base di lavoro. Un push su un branch separato non rende disponibile il codice agli altri branch.
- Usa un branch per sessione, ad esempio `refactor/s1`. Integra le dipendenze prima di iniziare. Per il lavoro parallelo usa worktree separati e database di prova distinti.
- I contratti [C0–C6](CONTRACTS.md) descrivono il comportamento. Chi produce un’interfaccia registra il simbolo reale e un test di esempio nella propria riga di stato. Evita doppie implementazioni.
- Mantieni funzionanti i comandi ancora necessari. Se serve un adattatore transitorio, indicane chiamante e data di rimozione logica in S7. Nessuna cancellazione automatica dei dati operativi.
- Ogni sessione modifica solo la propria riga di stato. S7 consolida i riferimenti e verifica l’insieme. Nessun invio AI o pubblicazione Drive durante i test.

## Esecuzione asincrona

Applica [AGENTS.md](../../AGENTS.md#execution-and-context-budget). All'avvio individua le prove lunghe e prepara i comandi appena la revisione da provare è stabile. Le schede indicano attività delegabili, senza imporre esecuzioni aggiuntive. Continua il lavoro indipendente su dati separati. Se cambia il codice interessato, rivaluta la validità della prova.

Quando resta solo una verifica esterna, registra in [STATUS](STATUS.md) la revisione, la prova pendente e il criterio per riprendere. Alla ripresa leggi il riepilogo locale e aggiorna la stessa riga. Un push da solo non sblocca le dipendenze.
