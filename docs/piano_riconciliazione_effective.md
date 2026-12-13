# Riconciliazione dei gap Effective e riallineamento del Blocco 2

Piano operativo del 13 dicembre 2026 · Base locale `ecc5369` con modifiche in corso · **M0–M4.5 completate**. M5 resta separata.

## Esito della pubblicazione

Tutti i 16 manifest attivi usano algoritmo 7 e politica `ai-gap-v2`. La verifica delle ricevute e il secondo merge hanno confermato il riuso della stessa generazione per ogni lotto. I 520.976 eventi esportati sono identici ai precedenti. Nessuna variazione di valori, esclusioni, provenienza, revisioni o decisioni AI. A Ravenna il ripristino dopo collisione ora mantiene l'ordine originale delle entità. Il confronto per ID ha confermato la stessa popolazione.

| Lotto | Eventi | OPEN prima | Nuove chiusure | OPEN dopo | COMPLETE | Chiuse | Da rivedere | Avvisi grafici |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2_LA SPEZIA | 21.363 | 609 | 0 | 609 | 590 | 617 | 490 | 0 |
| BENEVENTO | 35.870 | 39.604 | 19.075 | 20.529 | 286 | 286 | 1.233 | 52.151 |
| CALTANISSETTA | 27.367 | 2.940 | 12 | 2.928 | 611 | 611 | 278 | 6.014 |
| CATANZARO | 64.677 | 12.382 | 0 | 12.382 | 1.250 | 1.264 | 762 | 26.405 |
| COSENZA 0 / ricorrenti1 | 37.405 | 3.634 | 0 | 3.634 | 1.024 | 1.027 | 101 | 2.416 |
| COSENZA 0 / ricorrenti2 | 10.088 | 2.175 | 0 | 2.175 | 289 | 289 | 295 | 0 |
| COSENZA 1 | 14.629 | 2.677 | 0 | 2.677 | 347 | 353 | 76 | 1.625 |
| CROTONE | 641 | 254 | 0 | 254 | 20 | 35 | 6 | 0 |
| LATINA | 44.537 | 4.969 | 12 | 4.957 | 1.191 | 2.333 | 620 | 9.943 |
| LECCE | 7.606 | 1.638 | 0 | 1.638 | 139 | 139 | 121 | 4.866 |
| LECCO | 38.352 | 2.045 | 0 | 2.045 | 767 | 790 | 544 | 5.624 |
| RAVENNA | 32.869 | 40.008 | 211 | 39.797 | 106 | 108 | 959 | 33.238 |
| REGGIO EMILIA | 12.409 | 126 | 0 | 126 | 293 | 294 | 4 | 0 |
| ROMA 4 | 151.167 | 32.935 | 3 | 32.932 | 3.874 | 8.156 | 808 | 26.421 |
| TRIESTE | 19.598 | 551 | 105 | 446 | 417 | 417 | 63 | 141 |
| VERONA | 2.398 | 958 | 0 | 958 | 41 | 41 | 28 | 907 |
| **Totale** | 520.976 | 147.505 | 19.418 | 128.087 | 11.245 | 16.760 | 6.388 | 169.751 |

Le nuove chiusure confrontano le generazioni operative precedenti con quelle attuali. Nessuna riapertura. I gap RESOLVED passano da 924 a 20.342. Restano anche 21 NOT_REVIEWABLE a Caltanissetta. Il confronto interno ai singoli report parte invece da Parsed. Le pagine chiuse comprendono anche EMPTY_VALID e NON_ATTENDANCE. Gli avvisi grafici sono conteggi di entità, separati dai gap.

Il merge segnala ancora esito parziale in 11 lotti per decisioni AI non applicate. Le 6.388 pagine segnalate per revisione e le 6.368 con gap OPEN revisionabili sono misure distinte. La selezione delle prossime revisioni rimane nella fase successiva.

Per Roma 4 la prova isolata è stata divisa per titolare, mantenendo nello stesso gruppo tutte le pagine coinvolte nel controllo delle collisioni. Le 19.631 decisioni sono state confrontate in ordine con il report integrale precedente. Gli ancoraggi delle integrazioni sono stati ricalcolati sulle entità finali. Le copie di prova non sono necessarie per rieseguire la CLI.

I manifest Filtered esistenti precedono questa pubblicazione. Verificare i riferimenti di generazione e rigenerare il filtro prima di un nuovo ciclo a valle. Nessuna consegna è stata rigenerata.

Verifiche locali effettuate con pytest su merge, AI, pubblicazione Windows, avanzamento, Explorer, revisioni, integrità downstream e dipendenze. Nella suite estesa 110 test sono passati e il test HTTP su localhost è stato bloccato da Windows (10013). Lo stesso test è passato usando il gestore reale con trasporto in memoria. I nove test mirati sulla qualità includono anche la rivalutazione di una revisione che conserva l'ID dell'evento.

## Obiettivo e limiti

Ogni gap chiuso deve avere una spiegazione verificabile nelle entità finali. A parità di input devono rimanere identiche le timbrature, incluse esclusioni, provenienza e revisioni. Prima si corregge il merge, poi si ripubblicano i lotti verificati. Restano invariati i contratti `nursind.observations.v2` e CSV legacy. Nessuna nuova inferenza, OCR, parsing, filtro, pairing, conteggio o consegna. Si usano i comandi e gli artifact esistenti.

## M0 · Ricognizione completata

Lettura di `runs/Blocco 2-input/indice.json`, manifest e report della generazione Effective indicata per ciascuna delle 16 configurazioni, comprese le tre di Cosenza. Sono presenti 16 manifest Parsed e 16 file `integration/ai-observations.json`. Tutti gli Effective riportano algoritmo 6 e metadati AI, nessuno riporta `ai_gap_policy`. La presenza dei file non garantisce che gli input siano ancora validi. Verificare le ricevute in M1.

| Lotto | Pagine | Chiuse secondo il report | Gap OPEN |
|---|---:|---:|---:|
| 2_LA SPEZIA | 1.107 | 617 | 609 |
| BENEVENTO | 1.519 | 286 | 39.604 |
| CALTANISSETTA | 889 | 611 | 2.940 |
| CATANZARO | 2.026 | 1.264 | 12.382 |
| COSENZA 0 / ricorrenti1 | 1.128 | 1.027 | 3.634 |
| COSENZA 0 / ricorrenti2 | 584 | 289 | 2.175 |
| COSENZA 1 | 429 | 353 | 2.677 |
| CROTONE | 41 | 35 | 254 |
| LATINA | 2.953 | 2.331 | 4.969 |
| LECCE | 260 | 139 | 1.638 |
| LECCO | 1.334 | 790 | 2.045 |
| RAVENNA | 1.067 | 108 | 40.008 |
| REGGIO EMILIA | 298 | 294 | 126 |
| ROMA 4 | 8.964 | 8.156 | 32.935 |
| TRIESTE | 480 | 417 | 551 |
| VERONA | 69 | 41 | 958 |
| **Totale** | **23.148** | **16.758** | **147.505** |

Il contatore `effective_complete` include COMPLETE, EMPTY_VALID e NON_ATTENDANCE. I report precedenti possono riflettere lo stato prima dell'AI. Nei JSONL risultano anche 924 RESOLVED e 21 NOT_REVIEWABLE. I gap di pagina possono riassumere più lacune puntuali. Questi numeri non misurano le timbrature mancanti.

| Tipo OPEN | Totale | Con dipendenze |
|---|---:|---:|
| unresolved_period | 1.002 | 0 |
| unresolved_date | 33.948 | 7.202 |
| unresolved_event | 106.185 | 58.624 |
| page_review | 6.370 | 0 |

### Cosa conservare del lavoro locale

- `semantic/merge.py` applica lo storico attraverso `merge_documents`, incluse revisioni e controlli di integrità. Alcuni servizi di revisione chiamano direttamente questa funzione. Conservare il suo contratto intermedio.
- `integration/ai_review_materialization.py` chiama già `reassess` dopo `guard_collisions` sulle pagine del payload. Il merge ricalcola già `_quality_report` dopo l'AI. `semantic/ai_quality.py` e `tests/test_ai_quality.py` sono presenti localmente e ancora fuori dal commit di base. Preservarli insieme ai relativi chiamanti.
- `ai_quality.py` cerca date ed eventi tra le decisioni accettate. Manca il periodo. L'ordinamento che anticipa le date non copre tutte le dipendenze. `closed_by_integrations` richiede almeno un target evento e tratta solo alcune cause. `explorer/diagnostics.py` offre una simulazione sulle generazioni precedenti.
- Verifica iniziale superata su 15 test di `test_ai_quality.py` e `test_ai_review_apply.py`. Non è stata eseguita una ripubblicazione.

## M1 · Rendere affidabili il confronto e il riuso

1. Verificare per ogni lotto `current_parsed`, ricevute, digest dei documenti, storico e metadati AI rispetto all'Effective attivo. Separare obsolescenza della sola politica da variazioni degli input. Isolare i lotti con input cambiati, mancanti o corrotti. Conservare ID delle generazioni iniziali e firme dei dati nel contesto temporaneo della verifica.
2. Scrivere test che riproducano il caso reale di algoritmo 6 senza politica. Oggi il merge aggiunge la politica ai metadati ma `effective_inputs_match` la ignora. Condividere il confronto tra riuso, `semantic/inspection.py` e `semantic/downstream.py`. A modifica conclusa incrementare una volta `MERGE_ALGORITHM` e aggiornare la politica AI. Applicare quest'ultima solo con input AI.
3. Acquisire le statistiche Parsed prima di qualsiasi mutazione. Controllare che liste e dizionari condivisi da `merge_page` non permettano alla riconciliazione di mutare gli oggetti sorgente in memoria. Usare copie mirate.

**Accettazione** — una generazione con politica assente o diversa richiede merge quando pertinente. Una generazione valida con input identici viene riusata dopo i controlli di integrità. Nessuna pubblicazione operativa in questa fase.

## M2 · Unificare la decisione finale per pagina

Conservare il riconoscimento dei target storici di `semantic/gap_resolution.py` e la ricerca delle corrispondenze AI di `semantic/ai_quality.py`. Far convergere i candidati in una sola funzione che verifica le prove, applica le dipendenze e calcola la qualità. Eseguirla dopo la verifica globale delle collisioni, anche per pagine senza osservazioni quando interessate dallo storico. Riutilizzarla in anteprima su copie. Evitare una seconda applicazione dell'overlay.

| Gap | Prova minima proposta | Se la prova manca |
|---|---|---|
| Periodo | Entità periodo finale univoca, coerente con pagina e target | Lasciare aperto anche con eventi dello stesso mese. Non creare periodi a fini diagnostici |
| Data | Data finale univoca della riga, anche da più eventi concordi se il legame con la riga è certo | Bloccare per date discordanti, giorno incompatibile o riga incerta |
| Evento | Un solo evento finale READY, non escluso, con contesto compatibile e senza concorrenti plausibili | Non basta una stessa ora. Nessuna assegnazione arbitraria tra candidati |
| Revisione pagina | Ogni causa semantica spiegata e dipendenze soddisfatte | Mantenere aperta per cause sconosciute, assenza non provata o conflitti residui |

- Usare `gap_id` per le dipendenze come in `semantic/convert.py`. Risolvere in ordine topologico. Un ciclo o riferimento mancante blocca solo il ramo interessato. Un REDUNDANT soddisfa una dipendenza solo se si individua la prova finale equivalente.
- Per l'AI accettare added, updated e confirmed con riferimento finale valido. Cercare ambiguità nell'intero insieme finale. Una decisione protected, skipped, ambiguous, unresolved o global_conflict non prova una chiusura. Verificare anche le risoluzioni storiche dopo sostituzioni o esclusioni. Non riscrivere lo storico.
- Registrare `resolved_by`, `resolution_method` e `resolution_origin` solo per prove effettive. Preservare NOT_REVIEWABLE e CONFLICTING. Tenere separati i suggerimenti di continuità fra pagine di Explorer.
- In `integration/page_revisions.py` conservare la precedenza dello stato manuale e distinguere stato calcolato, effettivo e conflitto. Rivedere il blocco indiscriminato per qualsiasi revisione di entità. Segnalare le divergenze manuali senza cancellare i gap. Gestire in modo esplicito pagine senza target evento, sorgente discordante e risposte AI vuote.
- Separare la qualità grafica dalla completezza semantica. Un ancoraggio assente o non verificato resta un avviso. Se l'assenza rende ambiguo il legame con la riga, resta aperta la lacuna semantica.

**Accettazione** — test con catena periodo → data → evento, ordine invertito, ciclo, più timbrature sulla stessa data, orari duplicati, rollback per collisione, CSV solo, AI sola, combinazione con revisioni manuali, pagina senza eventi e bbox mancante. Stessa decisione in anteprima e pubblicazione a parità di input.

## M3 · Allineare report e pubblicazione

Costruire il riepilogo di lotto dalle pagine definitive prima di `semantic/publication.py`. Conservare `history`, `counts`, `ai_review`, `gap_states`, `integration_anchors`, `effective_complete` e il formato selettivo di `quality_by_page`. Includere anche variazioni dei gap a stato pagina invariato. Usare `pages.csv` per l'elenco completo.

| Sezione di merge_report.json | Definizione |
|---|---|
| gap_resolution | Confrontare Parsed ed Effective per coppia pagina e gap. Contare transizioni, riaperture, nuovi gap storici e metodo di risoluzione |
| gap_categories | Per entrambi gli stadi, distinguere semantici revisionabili e non revisionabili per stato. Contare separatamente gli avvisi grafici per entità e tipo, senza creare gap fittizi |
| page_states | Distribuzioni complete dei valori effettivi di ciascuno stadio, incluse pagine vuote e non pertinenti |
| review_required | Numero di pagine segnalate come da rivedere, coerente con il CSV. Esporre a parte le pagine con gap revisionabili, senza anticipare la selezione di Review Generation |

**Accettazione** — somma stati pagina uguale al totale, distribuzione JSONL identica a `gap_summary.json` e `gap_states`, riferimenti risolti esistenti, CSV coerenti con i documenti. Distinguere il confronto Parsed → Effective interno al report dal confronto fra vecchia e nuova generazione operativa. Quest'ultimo resta esterno al contenuto deterministico della generazione.

Verificare anche `tests/test_semantic_pipeline.py`, `tests/test_semantic_progress.py`, `tests/test_semantic_publication_windows.py` e `tests/test_explorer.py`. Coprire cache, input corrotti, seconda esecuzione, interruzione, errore parziale e attesa prolungata. Mantenere log INFO su stderr con avanzamento almeno ogni 15 secondi, riepilogo e percorsi, stdout breve anche con `--verbose`, JSON completo solo con `--json`. Aggiornare `docs/semantic_pipeline_v2.md` e `docs/shared_logic_registry.md`.

## M4 · Ripubblicare con controlli per lotto

1. Provare su copie temporanee isolate di Crotone (piccolo), Latina (storico misto), Caltanissetta (non revisionabili) e Ravenna (molti gap). Confrontare prima della pubblicazione operativa. Ripetere la verifica isolata sui lotti restanti, uno per volta.
2. Confrontare il multinsieme degli eventi per documento, pagina, ID, data e ora, verso, esclusione, stato di pairing e provenienza, oltre a `events.csv` normalizzato. Verificare identità di decisioni AI, revisioni e input. Qualsiasi differenza sostanziale blocca il lotto. Ispezionare un campione di chiusure per metodo e i casi ancora ambigui.
3. Solo dopo esito positivo, usare il comando esistente con `--lot` per i lotti verificati. Usare il comando globale solo se tutti e 16 hanno superato i controlli e gli input sono ancora identici.

```powershell
$run = 'runs/Blocco 2-input'
python src/scripts/merge_integrations.py --run $run --lot CROTONE
python src/scripts/merge_integrations.py --run $run
```

4. Verificare i manifest attivi, le ricevute e le firme finali. Una seconda esecuzione deve riusare la stessa generazione. In caso di errore interrompere l'estensione agli altri lotti, preservare le generazioni precedenti e identificare l'ultimo manifest valido. Nessuna modifica manuale ai JSON.
5. Aggregare in memoria i report attivi dei soli lotti verificati. Restituire per lotto e totale gap OPEN precedenti, chiusure effettive, riaperture, residui per categoria, avvisi grafici, COMPLETE, altre pagine chiuse, pagine da rivedere e differenze eventi. Segnalare lotti esclusi e stato parziale. Nessun nuovo report permanente.

**Conclusione** — 16 lotti verificati, zero differenze nelle timbrature, report coerenti e ripetibili. La riduzione dei gap è un risultato da misurare, senza soglia minima. Segnalare eventuali prodotti a valle legati alla generazione precedente senza rigenerarli.

## M4.5 · Diagnostica dei gap residui

Il 13 dicembre 2026 la politica `residual-v1` ha classificato tutti i 128.087 gap OPEN nelle 23.148 pagine dei 16 lotti. La sezione `diagnostics` di `merge_report.json` riporta i totali e il dettaglio per pagina in `by_page`. Il pannello Effective applica le stesse regole. Gli stati ufficiali, le decisioni AI, le revisioni e i 520.976 eventi restano invariati.

| Priorità | Gap | Interpretazione |
|---|---:|---|
| Critica | 62 | Data, ora e verso disponibili, orario assente tra gli eventi idonei sulla pagina. Controllare anche eventuali duplicati su altre pagine prima di integrare |
| Alta | 41.886 | Conflitti, ambiguità, date o periodi da verificare e segnali orari senza associazione certa |
| Media | 20.318 | 13.591 corrispondenze con verso inferito, 6.368 revisioni di pagina e 359 altri segnali |
| Bassa | 65.821 | 59.829 posizioni E/U ipotetiche e 5.992 date legate solo a tali posizioni |

**Lettura per lotto.** Le prime quattro colonne numeriche contano gap. Le ultime tre contano pagine. La colonna «In più» confronta la completezza dell’estrazione con lo stato ufficiale COMPLETE. I candidati critici sono possibili omissioni da controllare. Restano aperti anche gli altri casi, con priorità diversa.

| Lotto | E/U ipotetiche | Date collegate | Verso inferito | Critici | Pagine con critici | Estrazione completa | In più |
|---|---:|---:|---:|---:|---:|---:|---:|
| 2_LA SPEZIA | 118 | 0 | 0 | 0 | 0 | 590 | 0 |
| BENEVENTO | 12.651 | 1.505 | 0 | 14 | 5 | 479 | 193 |
| CALTANISSETTA | 1.459 | 501 | 0 | 6 | 6 | 612 | 1 |
| CATANZARO | 4.134 | 983 | 0 | 8 | 5 | 1.250 | 0 |
| COSENZA 0 / ricorrenti1 | 2.062 | 54 | 0 | 1 | 1 | 1.024 | 0 |
| COSENZA 0 / ricorrenti2 | 1.326 | 335 | 0 | 0 | 0 | 289 | 0 |
| COSENZA 1 | 1.884 | 1 | 0 | 0 | 0 | 347 | 0 |
| CROTONE | 242 | 6 | 0 | 0 | 0 | 20 | 0 |
| LATINA | 2.320 | 392 | 0 | 11 | 11 | 1.192 | 1 |
| LECCE | 276 | 118 | 0 | 1 | 1 | 139 | 0 |
| LECCO | 946 | 5 | 0 | 0 | 0 | 767 | 0 |
| RAVENNA | 20.369 | 859 | 13.591 | 17 | 13 | 256 | 150 |
| REGGIO EMILIA | 122 | 0 | 0 | 0 | 0 | 293 | 0 |
| ROMA 4 | 11.544 | 1.144 | 0 | 3 | 3 | 3.875 | 1 |
| TRIESTE | 244 | 63 | 0 | 0 | 0 | 462 | 45 |
| VERONA | 132 | 26 | 0 | 1 | 1 | 41 | 0 |
| **Totale** | 59.829 | 5.992 | 13.591 | 62 | 46 | 11.636 | 391 |

- **Estrazione.** 11.636 pagine complete, 3.600 parziali, 2.397 indeterminate e 5.515 non applicabili. Le 391 pagine aggiuntive conservano lo stato operativo PARTIAL (241) o UNRECOGNIZED (150). Le 6.388 pagine segnate per revisione restano tali.
- **Affidabilità.** 5.998 pagine con almeno un blocco. Gli eventi idonei con verso inferito sono 21.031, compresi quelli senza gap aperto corrispondente. Le associazioni multiple restano ambigue. La presenza di un blocco ha precedenza sul verso inferito nel riepilogo.
- **Tracciabilità.** 11.115 pagine con avvisi grafici. Le 46.589 entità senza posizione e le 123.162 con posizione AI non verificata sono conteggiate a parte.
- **Controlli.** Verificati input, manifest, ricevute, identità delle generazioni e uguaglianza di tutti i file salvo il report, che conserva i campi precedenti. Seconda esecuzione invariata a Crotone. I 16 Filtered restano legati a generazioni precedenti.

**Test M4.5.** Superati 76 test Python e 5 test del viewer. Build Vite completata. Resta un avviso di deprecazione per `fitz`.

## M5 · Interventi successivi

Allineare la selezione di Review Generation e la copertura allo stato Effective, poi aggiungere in Explorer l'aggregazione dei report pubblicati. Il viewer legge i gap pubblicati senza simularne la chiusura. I riferimenti alle anteprime in M0 e M2 descrivono il piano iniziale. Tenere separati i due ingressi AI e CSV. Rimandare ogni intervento sulle consegne a una richiesta dedicata.

**Ripresa tra sessioni** — aggiornare questa pagina dopo ogni milestone con verifiche svolte, test falliti, lotti verificati e prossimo passo. Alla ripresa ricontrollare il diff locale e gli ID delle generazioni prima di usare i numeri di M0.
