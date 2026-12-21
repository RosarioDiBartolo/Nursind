# Stato delle sessioni

S0 ha prodotto il piano. S1 e S2 sono integrate in `main` (fast-forward a `4e9fab9f9ffd`). La base verificata è Nursind `abf472f94b5a` e NursindExplorer `84d150408d3c` su main. Verifica gli aggiornamenti prima di partire.

| Scheda | Prerequisiti integrati | Stato | Branch e commit codice | Simbolo e test di riferimento | Residui o blocchi |
|---|---|---|---|---|---|
| [S1](S1.md) | S0 | Verificata | `refactor/s1` — `fab7681db4b161542075d3816e3fc048767fefa2` | `Workspace.checkpoints(lot)`, `CheckpointStore.confirm(..., db=db)`, `CHECKPOINT_ACTIONS`, [contratto operativo](CHECKPOINTS.md); `test_indexed_resume_does_not_open_12000_completed_outputs` (58 test mirati/regressioni passati, Ruff OK) | S2: migrare Scan/Extract e ritirare audit OCR storico; S3: migrare Parse; S4–S7: step restanti e dismissione delivery legacy. Test HTTP Explorer esterno a S1 interrotto per attesa; da rieseguire in S6. Integrata in `main`. |
| [S2](S2.md) | S1 (base `refactor/s1`) | Verificata | `refactor/s2` — `a582622187164a4fc768c596244414fce72b422f` | `read_inventory(artifacts)`, `resolve_document(artifacts, file_id)`, `source_store(artifacts).resolve(sha256)`; [contratti e handoff](INGESTION.md); 58 test offline passati, Ruff e diff check OK; ripresa, refresh, PDF/ZIP duplicato, cache legacy, verifica hash e recupero senza OCR/parser | Integrata in `main`; S3 migrare Parse e collegare le ricevute; S7 ritirare percorsi legacy di mapping/consegna e lettori del report JSON. Indici Extract/CSV e checkpoint OCR su disco conservati. Storici privi di hash richiedono verifica/nuova estrazione; nessuna prova su Drive reale. |
| [S3](S3.md) | S2 | Verificata | `refactor/s3` - `929610313fc24e1d54d564ebb74de80f5c353194` | `Workspace.read_parsed(lot, document_id=None)`, `read_documents`, [handoff e ripristino](PARSED.md). 52 test finali superati, Ruff e diff OK, SHA remoto verificato. Parità integrale su fixture, doppio import senza OCR/parser, copia, arresto, delta e ripresa. | Riprendere con Parse Resume. Conservare manifest e adattatori legacy fino a S7. Da integrare in main. D2 prima di S4. Nessuna prova su blocco reale. Snapshot AI su cartelle da adattare. Suite estesa: test_manual_empty_classification_reconciles_every_operational_view fallisce anche sulla base e2fed8e (recovery_pages 0 anziché 1), da riesaminare in Explorer. |
| [S4](S4.md) | S3, D2 verificata | IN_PROGRESS | `codex/refactor-s4` - `14ed559` | `Workspace.pages` multi-lotto con gruppi lotto/documento, conteggi filtrati prima della paginazione e controllo revisione. 17 test Workspace offline superati, Ruff sul modulo query e diff check OK. | Tre test HTTP esclusi dalla verifica offline dopo un'attesa in TestClient. Da completare consolidamento proiezioni, funzioni C5 per Explorer e selezione, gruppi dipendente, contratto D3 e parità operativa. |
| [S5](S5.md) | S4 | In attesa | — | — | — |
| [S6](S6.md) | S4 | In attesa | — | — | Indicare entrambi i repository |
| [S7](S7.md) | S4 per Delivery, S5 e S6 per chiusura | In attesa | — | — | — |

Aggiorna solo la tua riga. Registra lo SHA del commit di codice prima del commit di stato oppure usa un riferimento a PR. Riporta l’esito dei test, gli adattatori da ritirare e le verifiche mancanti. Indica “Verificata” solo dopo i test e la verifica del push. Una sessione in attesa può iniziare appena i prerequisiti risultano integrati. Non incollare log, identificativi dei dipendenti o dati delle run.

## Follow-up diagnostici e review

Stato dei follow-up funzionali (quelli senza riga sono pianificati): [D1–D4](REVIEW_DIAGNOSTICS.md). Conservare gli esiti delle migrazioni e registrare separatamente SHA, benchmark e blocchi dei follow-up; nessuna modifica alle righe di sessioni in corso.

| Follow-up | Dipendenza | Stato | Branch | Prove | Residui o blocchi |
|---|---|---|---|---|---|
| D1 | S2 | VERIFIED | `refactor/d1` - `a02db67a6607c976e1d8ea728fc044480b2cb661` | [Benchmark orientamento](../benchmark.md#one-page-orientation-diagnostic-d1), 76 test offline superati, Ruff e diff OK. Base diagnostica `c384fad` (stesso albero di `74dc94b`). | Chiusura accettata con deroga al confronto finale sul campione A. Nessun refresh operativo. |
| D2 | S3 | VERIFIED | `codex/refactor-d2` - `79e0716` | 42 test mirati superati. Confronto `d2-pdf-mirato` con `50b6883` su 7 pagine verificate nei PDF originali di 6 documenti di La Spezia. I 5 falsi positivi di review sui saldi passano da REVIEW_REQUIRED a EXCLUDED. I 60 eventi di riferimento sulle 2 pagine di controllo restano identici per data, ora e verso, senza eventi extra o mancanti. | Esito circoscritto al campione mirato. Il test sul riuso OCR fallisce identicamente sulla base e sul candidato. Nessuna rigenerazione operativa. |

### D1 — passaggio di consegne

- S2 integrata. Campione A con colonna giorni tagliata, PDF a 0°, testo nativo inutilizzabile. Legacy e adaptive scartano l'anteprima a 270° con 12 intestazioni, titolo e 107 orari per assenza di giorni. A 180° la mediana è alta ma mancano le intestazioni. Il solo conteggio degli orari include anche durate.
- Campione B con giorni visibili ma solo due riconosciuti in anteprima, 12 intestazioni e 155 orari a 270°. Baseline su entrambe le pagine a 300 DPI con preprocessing, 14/14 letture riuscite. Le due strategie scelgono 0° (A: 12 orari, B: 2), 5 inferenze per pagina e strategia. Forzando 270° si ottengono rispettivamente 107 e 169 orari.
- `attendance-columns-v2` accetta anche una tabella con meno di tre giorni, titolo, almeno tre coppie E/U sulla stessa riga, mediana ≥85, almeno 12 orari e guadagno ≥6 su una base senza intestazioni e con meno di tre giorni. Anteprima e lettura completa devono superare la verifica nel percorso legacy. Nessuna modifica alle chiavi di checkpoint, ai giorni o alle timbrature.
- Campione B dopo la correzione, a parità di PDF e configurazione. Legacy e adaptive scelgono 270° e riproducono il layout forzato, con 38/38 orari nelle celle di riferimento, zero extra e nessun riquadro fuori pagina. Inferenze da 5 a 8 per strategia. Tempi da 127,9 a 112,4 s e da 109,9 a 92,1 s rispettivamente. Il confronto riguarda le celle stampate, senza validazione di eventi datati o review a valle.
- Campione A senza report automatico finale. Il committente ha accettato la chiusura senza ripetere la prova e richiesto la pulizia delle copie temporanee.

## Stato delle verifiche

Mantieni «In attesa» per prerequisiti mancanti. Per le sessioni avviabili usa READY (Pronta), IN_PROGRESS (In corso), AWAITING_VALIDATION (implementazione pubblicata sul branch, prove obbligatorie pendenti) e VERIFIED (Verificata, test superati e push verificato). Per una prova fallita torna a IN_PROGRESS e annota il blocco. L'integrazione nella base di lavoro va verificata separatamente.

In «Residui o blocchi» indica prova, revisione, riferimento generico al report e criterio di ripresa. Per D1–D4 aggiungi una riga per follow-up all'avvio senza alterare lo stato delle migrazioni.
