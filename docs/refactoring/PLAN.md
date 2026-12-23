# Nursind · Piano operativo del refactoring

**Attivita correnti - [S6](S6.md), D8 e [D8.5](REVIEW_DIAGNOSTICS.md#d85--suffissi-orari-e-copertura-celle-timbratura-22122026).** OCR CID completato; Parse fermato dopo 11 lotti per guardia sulle timbrature. Consulta [STATUS](STATUS.md).

Il flusso è Scan → Collect PDFs → Extract → Parse. Scan pubblica l’inventario, Collect conserva gli originali verificati, Extract produce testo e OCR, Parse scrive in SQLite. Per estrarre dai soli originali raccolti usa [Extract offline](../ingestion.md#offline-extraction). Resta disponibile Extract diretto online. Workspace compone le correzioni. Explorer e review interrogano le stesse pagine. Delivery applica il filtro delle mezzanotti prima dei conteggi.

## Priorità operative

| Priorità | Scheda | Prerequisito | Risultato |
|---|---|---|---|
| P0 | [D5](REVIEW_DIAGNOSTICS.md#d5---parse-lacune-semantiche-non-bloccanti-follow-up-s3-p0) | S3 | Parse robusto: lacune in review, prosecuzione e checkpoint dei documenti indipendenti; prima della validazione operativa S6 |
| P0 | [S2.1A](S2.1A.md) | S2 | Raccolta riprendibile per lotto o blocco, senza OCR né parser, con report di copertura |
| P1 | [S2.1B](S2.1B.md) | S2.1A integrata | Extract offline dagli originali raccolti, senza credenziali Drive |
| P1 | [M1](M1.md) | S1 e S2 | Monitoraggio condiviso di documenti, pagine, trasferimenti e attese |
| P1 | [D6](REVIEW_DIAGNOSTICS.md#d6---extract-recupero-mirato-delle-letture-ocr-shadow) | S2 | Recupero OCR riprendibile in shadow, benchmark indipendente prima di applicare correzioni canoniche |

| P0 | [D7](REVIEW_DIAGNOSTICS.md#d7--recupero-presenze-da-layout-e-periodo-22122026) | S3, D5 | Tre fix verificati; recupero CID mirato, poi Parse completo |
| P0 | [D8.1](REVIEW_DIAGNOSTICS.md#d81--righe-e-orari-indipendenti) | D7 | Geometria giornaliera e candidati anche quando direzione ignota |
| P1 | [D8.2](REVIEW_DIAGNOSTICS.md#d82--periodo-con-evidenze-concordanti) | D8.1 | Periodi corroborati, conflitti espliciti |
| P1 | [D8.3](REVIEW_DIAGNOSTICS.md#d83--classificazione-documentale) | D8.1 | Esclusioni positive e cartellini realmente vuoti |
| P2 | [D8.4](REVIEW_DIAGNOSTICS.md#d84--qualità-regionale-extract) | D7, D8.1 | Identificazione celle e righe visibili ma non lette |
| P0 | [D8.5](REVIEW_DIAGNOSTICS.md#d85--suffissi-orari-e-copertura-celle-timbratura-22122026) | D8.1 | Recupero contestuale suffisso e controllo copertura evento/gap |
| P0 | [D9](REVIEW_DIAGNOSTICS.md#d9--compatibilita-e-invalidazione-selettiva-parser) | S3, D8.5 | Versioni patch dichiarative, invalidazione sicura per ambito, riuso receipt e provenienza |
| P0 | [D10](REVIEW_DIAGNOSTICS.md#d10--formati-orari-compatti-e-frammentati) | D8.5, D9 | Recupero contestuale HHMM0, frammenti e gap; patch selettiva D9, verifica su baseline D8.5 e delta effettivo prima della review |

M1 monitora Collect ed Extract, compresa la modalità offline. Durante la raccolta usa una revisione stabile e dati separati da sviluppo e test. Nessun altro coordinatore deve scrivere sullo stesso lotto.

## Avvio di una sessione

Copia il prompt cambiando solo la sigla. Per S6 servono entrambi i repository. La ricerca di pagine correlate è divisa in backend CLI/contratto e UI di import (S6.1); non serve un query builder grafico.

> Implementa S2.1A di docs/refactoring. Segui le istruzioni della repository, verifica i prerequisiti in STATUS.md, leggi la scheda S2.1A.md e le sole sezioni richiamate di CONTRACTS.md. Applica la sezione [Pulizia di fine sessione](#pulizia-di-fine-sessione), esegui i test di accettazione, registra il passaggio di consegne, fai commit e push su main e verifica lo SHA remoto. Segnala ciò che resta da verificare.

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
| 5 | [S6](S6.md) | Explorer Bulk, miniature, selezione e import ricerche diagnostiche |
| 5 | [S7](S7.md) | Delivery, integrazione finale e dismissione legacy |

S1 → S2 → S3 → D2 → S4 è la sequenza per Workspace. [D1–D4](REVIEW_DIAGNOSTICS.md) dettaglia le prove. D1 segue S2. S4 integra D3 e fissa il contratto di D4 che S5 e S6 completano. Le priorità operative sopra non bloccano questo percorso.

S5 è integrata. S6 e D5 possono preparare prove indipendenti, ma le modifiche alla repository devono essere serializzate su main. S5 implementa il servizio di review e la CLI, S6 l’adattatore HTTP e la UI. Usano lo stesso esempio di selezione fissato da S4. S7 può preparare prove Delivery, senza modifiche parallele a main. Per spendere meno token in coordinamento, avvia S7 dopo S5 e S6. Per la chiusura finale verifica anche S2.1A, S2.1B e M1 insieme a S5 e S6.

## Regole di passaggio

- Verifica [STATUS](STATUS.md) e la presenza dei commit richiesti nella base di lavoro. Un push su un branch separato non rende disponibile il codice agli altri branch.
- Decisione operativa 22/12/2026: un solo checkout e branch `main` per repository; non creare altri branch/worktree. Serializzare le modifiche allo stesso codice; durante elaborazioni in corso svolgere solo lavoro indipendente che non cambia i moduli utilizzati dalla run. Usa database sintetici distinti. I vecchi riferimenti branch delle schede sono storici e non autorizzano a ricrearli.
- I contratti [C0–C6](CONTRACTS.md) descrivono il comportamento. Chi produce un’interfaccia registra il simbolo reale e un test di esempio nella propria riga di stato. Evita doppie implementazioni.
- Mantieni funzionanti i comandi ancora necessari. Se serve un adattatore transitorio, indicane chiamante e data di rimozione logica in S7. Nessuna cancellazione automatica dei dati operativi.
- Ogni sessione modifica solo la propria riga di stato. S7 consolida i riferimenti e verifica l’insieme. Nessun invio AI o pubblicazione Drive durante i test.

## Pulizia di fine sessione

### Flussi e file obsoleti

Ogni agente applica [Simplification First](../../AGENTS.md#simplification-first) al flusso che modifica. Cerca percorsi duplicati, condizioni o fallback superati, vecchie configurazioni, comandi, script, test e riferimenti rimasti dopo la sostituzione. Controlla i chiamanti diretti e indiretti, inclusi registri degli step, CLI, CI, notebook, Explorer e import di run storiche. L’assenza di import Python da sola non dimostra che un comando sia inutilizzato.

- **Rimuovi nella stessa modifica** i componenti del tuo ambito di cui hai verificato la dismissione. Aggiorna i riferimenti e conserva la copertura di regressione. Verifica il percorso sostitutivo, la ripresa e le migrazioni interessate.
- **Conserva e segnala** ciò che serve ancora o richiede prove ulteriori. Nella tua riga di [STATUS](STATUS.md) indica percorso o comportamento, chiamante residuo o dubbio, scheda responsabile e prova necessaria per rimuoverlo. [S7](S7.md) riesamina i casi trasversali e quelli rimasti aperti.
- **Riferisci al committente** cosa hai rimosso, cosa hai mantenuto e perché, con le verifiche eseguite. Se non hai trovato candidati, indica brevemente quale flusso hai controllato. Proteggi sempre dati operativi, integrazioni accettate e diagnostica attiva.

### Worktree dopo l’integrazione

L’agente uscente indica nel passaggio di consegne se il proprio worktree serve ancora a prove, run o altre sessioni. Chi integra il branch verifica i worktree rilasciati dopo ogni integrazione. S7 ripete il controllo finale. Questa attività non blocca S2.1A.

1. Da un altro checkout esegui `git worktree list --porcelain`. Conferma il rilascio da parte della sessione e l’integrazione del lavoro nella destinazione prevista. Verifica anche eventuali commit locali o HEAD scollegati. Conserva il checkout principale e quelli attivi, bloccati, non integrati o di stato incerto.
2. Per ogni candidato controlla il percorso assoluto, le modifiche locali, i file non tracciati e ignorati, i submodule e le dipendenze di processi o run. Un albero Git pulito può ancora contenere dati locali. In caso di dubbio conserva il worktree e annota il motivo.
3. Per un worktree rilasciato e verificato usa `git worktree remove "<percorso-verificato>"` senza forzare. Per registrazioni orfane esamina `git worktree prune --dry-run --verbose`. Prima di applicare `git worktree prune --verbose` verifica **tutti** i candidati, escludendo percorsi spostati o dischi temporaneamente scollegati. In caso contrario rinvia la potatura.
4. Ripeti l’inventario e riferisci worktree rimossi, registrazioni ripulite e casi rinviati. Evita cancellazioni manuali di cartelle, rimozioni forzate e cancellazioni di branch. Nel repository registra solo riferimenti tecnici privi di percorsi personali.

## Esecuzione asincrona

Applica [AGENTS.md](../../AGENTS.md#execution-and-context-budget). All'avvio individua le prove lunghe e prepara i comandi appena la revisione da provare è stabile. Le schede indicano attività delegabili, senza imporre esecuzioni aggiuntive. Continua il lavoro indipendente su dati separati. Se cambia il codice interessato, rivaluta la validità della prova.

Quando resta solo una verifica esterna, registra in [STATUS](STATUS.md) la revisione, la prova pendente e il criterio per riprendere. Alla ripresa leggi il riepilogo locale e aggiorna la stessa riga. Un push da solo non sblocca le dipendenze.

### Esecuzione D8 a contesto ridotto

Una sessione per dominio, massimo due agenti contemporanei con file
strettamente disgiunti. S6 e D8.1 possono avanzare in parallelo su fixture;
D8.2/D8.3 seguono la stabilizzazione del contratto delle righe, D8.4 solo
dopo l'OCR operativo in corso. Commit e push coordinati in sequenza su main.
Non cambiare core/parsing.py, versioning Extract o moduli OCR mentre Extract
sta elaborando; nessuna modifica a runs, checkpoint o sorgenti durante le prove.
Riusare il campione congelato D7 e le famiglie correlate, non rigenerare il blocco
per ogni tentativo. Misurare parità degli eventi corretti e recupero dei mancanti.
