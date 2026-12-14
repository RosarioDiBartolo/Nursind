# Riconciliazione Effective · ai-gap-v4

## Stato e perimetro

Verifica locale del 14 dicembre 2026. Base v3 `0f5013a`, sviluppo su `e8d5b90` dopo i primi due interventi v4. Merge 11, diagnostica residual-v2. Generazioni attive lasciate invariate.

| Fase | Stato e criterio di accettazione |
|---|---|
| M0 | Verificata la baseline sui 15 lotti del Blocco 2 escluso Catanzaro. `gap_impact.py` separa impatto, causa di calendario e categoria operativa. |
| M1 | Un evento READY del parser può fornire una prova indipendente anche senza payload AI. L'orario da solo non identifica l'evento. |
| M2 | Le correzioni usano lo storico per attributo e i metodi di `gap_association.py`. Un'ora in un altro giorno non prova un conflitto. |
| M3 | `gap_dependencies.py` procede fino a stabilizzazione. Per una timbratura con tutti gli attributi espliciti il solo periodo privo di evidenze può essere documentale. Restano bloccanti cicli, riferimenti mancanti e conflitti. |
| M4 | Prove di data tramite riga coerente e di mese tramite giornate concordanti. Nessuna entità sintetica. |
| M5 | `inferred_ready` separa l'acquisizione dall'affidabilità. I metadati originali restano consultabili. |
| M6 | `page_quality` richiede copertura delle cause, coerenza e assenza di impedimenti. Restano efficaci le revisioni manuali. |
| M7 | Il merge invalida il riuso precedente. Gap Report conserva stati e testimoni. Explorer usa la diagnostica condivisa. Summary ed export riusano DeliveryGaps. |
| M8 | Replay e secondo passaggio sulle pagine con lacune. Verificati contenuto delle entità, stabilità di qualità, record pagina e gap. |

## Risultati

7.794 documenti, 21.147 pagine, 456.936 eventi READY. I 136.118 gap conservano l'identità. Le lacune aperte scendono di 14.174. Di queste, 13.591 erano segnalazioni di verso inferito a Ravenna. Le lacune critiche e alte scendono di 294. Le critiche aumentano di 8 perché 91 coincidenze di orario su giorni diversi sono ora classificate come 83 versi sconosciuti e 8 timbrature mancanti.

La regola corrente di consegna include anche i fallimenti di estrazione. Rispetto alle 3.061 pagine nei vecchi summary si aggiungono 21 pagine di Caltanissetta e 3 di Roma 4. Il confronto omogeneo passa da 3.085 a 2.988 pagine.

| Lotto | Aperte v3 | Aperte v4 | Alte e critiche v3 | Alte e critiche v4 | Pagine consegna v3 | Pagine consegna v4 |
|---|---:|---:|---:|---:|---:|---:|
| 2_LA SPEZIA | 609 | 609 | 0 | 0 | 0 | 0 |
| BENEVENTO | 19832 | 19715 | 4242 | 4231 | 819 | 819 |
| CALTANISSETTA | 2762 | 2728 | 544 | 514 | 168 | 156 |
| COSENZA/0. ASP Cosenza - MENSA - Vecchi ricorrenti/ricorrenti1 | 2449 | 2389 | 233 | 173 | 48 | 40 |
| COSENZA/0. ASP Cosenza - MENSA - Vecchi ricorrenti/ricorrenti2 | 2175 | 2175 | 219 | 219 | 186 | 186 |
| COSENZA/1. ASP Cosenza MENSA - Nuovi ricorrenti | 2319 | 2293 | 364 | 338 | 44 | 44 |
| CROTONE | 254 | 254 | 0 | 0 | 0 | 0 |
| LATINA | 3972 | 3882 | 710 | 646 | 461 | 432 |
| LECCE | 918 | 908 | 406 | 396 | 88 | 87 |
| LECCO | 1917 | 1917 | 422 | 422 | 156 | 156 |
| RAVENNA | 39516 | 25804 | 3738 | 3738 | 719 | 719 |
| REGGIO EMILIA | 126 | 126 | 0 | 0 | 0 | 0 |
| ROMA 4 | 25922 | 25816 | 12504 | 12430 | 363 | 318 |
| TRIESTE | 409 | 402 | 39 | 32 | 12 | 11 |
| VERONA | 766 | 754 | 580 | 568 | 21 | 20 |

| Categoria | v3 | v4 |
|---|---:|---:|
| AMBIGUOUS_EVENT | 3 | 3 |
| DATE_CONFLICT | 15954 | 15863 |
| DIRECTION_CONFLICT | 39 | 39 |
| EVENT_CONFLICT | 399 | 399 |
| EXPECTED_DATE | 4925 | 4898 |
| EXPECTED_EVENT | 55611 | 55415 |
| INFERRED_DIRECTION | 13591 | 0 |
| MISSING_EVENT | 54 | 62 |
| PAGE_REVIEW | 5459 | 5393 |
| UNASSOCIATED_EVENT | 2639 | 2631 |
| UNKNOWN_DIRECTION | 524 | 607 |
| UNRESOLVED_DATE | 4237 | 3951 |
| UNRESOLVED_PERIOD | 511 | 511 |

| Priorità | v3 | v4 |
|---|---:|---:|
| critical | 54 | 62 |
| high | 23947 | 23645 |
| low | 60536 | 60313 |
| medium | 19409 | 5752 |

| Metodo o stato residuo | v3 | v4 |
|---|---:|---:|
| NOT_REVIEWABLE | 21 | 21 |
| OPEN | 103946 | 89772 |
| ai_event_match | 10515 | 10515 |
| ai_propagated_date | 0 | 480 |
| ai_row_date | 4800 | 4802 |
| ai_semantic_match | 0 | 8 |
| consistent_ai_month | 211 | 211 |
| exact_target | 921 | 921 |
| final_entity | 9148 | 9148 |
| inferred_ready | 0 | 13591 |
| page_quality | 177 | 243 |
| parser_calendar | 0 | 27 |
| unique_ai_clock | 6379 | 6379 |

## Limiti e ripresa

La maggior parte dei conflitti di data resta aperta. Su 15.863 casi residui, 15.738 presentano incoerenza del giorno della settimana, 71 date discordanti e 54 date invalide. Nessuna correzione con prova sufficiente di superamento del conflitto è emersa nel replay. I test sintetici coprono i casi positivi. Prima di ampliare le regole, controllare le evidenze disponibili a Roma 4 e Ravenna. Le 55.415 posizioni attese senza prova di un orario restano distinte dalle timbrature mancanti.

Il benchmark isola la riconciliazione sulle entità v3 già materializzate. Non certifica la ripubblicazione end-to-end delle 15 generazioni. Per replicarlo leggere i manifest attivi v3, raggruppare le decisioni di `merge_report.ai_review` per pagina, usare `classify_gaps` di 0f5013a prima e quello corrente dopo due chiamate a `reassess`. Confrontare gli hash SHA-256 della serializzazione JSON delle entità, stati e priorità. Per entrambe le versioni applicare `DeliveryGaps` con `failures` del lotto. I risultati locali in `runs/benchmark-v4/comparison.json` riportano le generazioni e i conteggi per lotto. Per le consegne confrontare i campi con suffisso `current_delivery`. In `comparison.jsonl` ogni riga contiene il lotto, gli identificatori pseudonimizzati del documento e della pagina, l'impronta delle entità e le due distribuzioni. Aggregare per lotto e documento per il dettaglio documentale.

Per pubblicare usare il [comando di merge](riconciliazione_gap.md#verifica-e-aggiornamento) con gli input salvati. Il solo aggiornamento dei summary non rivaluta le prove. Selezione, batch, osservazioni, materializzazione e regole di conteggio restano invariati.

## Test

Eseguire con Python dell'ambiente di progetto.

```powershell
python -m pytest -q tests/test_ai_quality.py (Get-ChildItem tests/test_gap*.py).FullName tests/test_residual_diagnostics.py tests/test_ai_review_apply.py tests/test_semantic_pipeline.py tests/test_semantic_progress.py tests/test_semantic_publication_windows.py tests/test_explorer.py
```

Esito locale del 14 dicembre 2026. Suite estesa di 84 test superata con un avviso di deprecazione di fitz. Dopo l'aggiunta del caso sulle due giornate del parser, tutti gli 11 test di test_gap_v4.py sono passati. Per i test Windows è stata usata una directory temporanea dedicata con permessi ereditati, perché la creazione privata di pytest provocava WinError 5. Nessuna modifica persistente ai permessi.
