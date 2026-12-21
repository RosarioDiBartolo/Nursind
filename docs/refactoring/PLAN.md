# Nursind · Piano operativo del refactoring

**Prima attività da avviare · P0 — [S2.1A, raccolta autonoma dei PDF](S2.1A.md).** Richiede solo S2, già integrata. Apri un worktree separato e lascia proseguire D2. Appena la raccolta supera le prove di accettazione, può partire sui blocchi scelti senza attendere S2.1B, M1 o S4.

Oggi Extract acquisisce anche i PDF. Il flusso previsto è Scan → Collect PDFs → Extract → Parse. Scan pubblica l’inventario, Collect conserva gli originali verificati, Extract produce testo e OCR, Parse scrive in SQLite. Workspace compone le correzioni. Explorer e review interrogano le stesse pagine. Delivery applica il filtro delle mezzanotti prima dei conteggi.

## Priorità operative

| Priorità | Scheda | Prerequisito | Risultato |
|---|---|---|---|
| P0 | [S2.1A](S2.1A.md) | S2 | Raccolta riprendibile per lotto o blocco, senza OCR né parser, con report di copertura |
| P1 | [S2.1B](S2.1B.md) | S2.1A integrata | Extract offline dagli originali raccolti, senza credenziali Drive |
| P1 | [M1](M1.md) | S1 e S2 | Monitoraggio condiviso di documenti, pagine, trasferimenti e attese |

Avvia M1 in parallelo se c’è capacità. S2.1A usa subito i log INFO e gli heartbeat esistenti. M1 cura gli helper comuni e integra Collect dopo la disponibilità di S2.1A. Durante la raccolta usa una revisione stabile e dati separati da sviluppo e test. Nessun altro coordinatore deve scrivere sullo stesso lotto.

## Avvio di una sessione

Copia il prompt cambiando solo la sigla. Per S6 servono entrambi i repository.

> Implementa S2.1A di docs/refactoring. Segui le istruzioni della repository, verifica i prerequisiti in STATUS.md, leggi la scheda S2.1A.md e le sole sezioni richiamate di CONTRACTS.md. Esegui i test di accettazione, registra il passaggio di consegne, fai commit e push sul branch di lavoro e verifica lo SHA remoto. Segnala ciò che resta da verificare.

Ogni scheda è autonoma. Apri nuove chat senza trasferire la conversazione precedente. Segui le letture obbligatorie del repository. Per il resto parti dai simboli indicati ed estendi la ricerca solo per dipendenze concrete. Usa dati sintetici per i test e copie isolate per le verifiche di migrazione.

## Migrazioni e dipendenze diagnostiche

| Fase | Scheda | Risultato che sblocca il lavoro successivo |
|---|---|---|
| 1 | [S1](S1.md) | Checkpoint, invalidazione e API del lavoro pendente |
| 2 | [S2](S2.md) | Inventario, PDF verificati e accesso agli input del parser |
| 3 | [S3](S3.md) | Parsed in SQLite con integrazioni preservate |
| 3 | [D2](REVIEW_DIAGNOSTICS.md) | Validazione della rilevanza e della confidenza dopo S3, prima di S4 |
| 4 | [S4](S4.md) | Composizione, indice pagine e contratto di selezione, inclusi D3 e la parte SQL/API di D4 |
| 5 | [S5](S5.md) | Policy AI, diagnostica e pacchetti |
| 5 | [S6](S6.md) | Explorer Bulk, miniature e selezione |
| 5 | [S7](S7.md) | Delivery, integrazione finale e dismissione legacy |

S1 → S2 → S3 → D2 → S4 è la sequenza per Workspace. [D1–D4](REVIEW_DIAGNOSTICS.md) dettaglia le prove. D1 segue S2. S4 integra D3 e fissa il contratto di D4 che S5 e S6 completano. Le priorità operative sopra non bloccano questo percorso.

Dopo S4, S5 e S6 possono lavorare in parallelo su branch distinti. S5 implementa il servizio di review e la CLI, S6 l’adattatore HTTP e la UI. Usano lo stesso esempio di selezione fissato da S4. S7 può iniziare la sola Delivery in parallelo. Per spendere meno token in coordinamento, avvia S7 dopo S5 e S6. Per la chiusura finale verifica anche S2.1A, S2.1B e M1 insieme a S5 e S6.

## Regole di passaggio

- Verifica [STATUS](STATUS.md) e la presenza dei commit richiesti nella base di lavoro. Un push su un branch separato non rende disponibile il codice agli altri branch.
- Usa un branch per sessione, ad esempio `refactor/s1`. Integra le dipendenze prima di iniziare. Per il lavoro parallelo usa worktree separati e database di prova distinti.
- I contratti [C0–C6](CONTRACTS.md) descrivono il comportamento. Chi produce un’interfaccia registra il simbolo reale e un test di esempio nella propria riga di stato. Evita doppie implementazioni.
- Mantieni funzionanti i comandi ancora necessari. Se serve un adattatore transitorio, indicane chiamante e data di rimozione logica in S7. Nessuna cancellazione automatica dei dati operativi.
- Ogni sessione modifica solo la propria riga di stato. S7 consolida i riferimenti e verifica l’insieme. Nessun invio AI o pubblicazione Drive durante i test.

## Esecuzione asincrona

Applica [AGENTS.md](../../AGENTS.md#execution-and-context-budget). All'avvio individua le prove lunghe e prepara i comandi appena la revisione da provare è stabile. Le schede indicano attività delegabili, senza imporre esecuzioni aggiuntive. Continua il lavoro indipendente su dati separati. Se cambia il codice interessato, rivaluta la validità della prova.

Quando resta solo una verifica esterna, registra in [STATUS](STATUS.md) la revisione, la prova pendente e il criterio per riprendere. Alla ripresa leggi il riepilogo locale e aggiorna la stessa riga. Un push da solo non sblocca le dipendenze.
