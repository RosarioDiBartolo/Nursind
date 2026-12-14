# Effective · Contratto di riconciliazione delle lacune

**Regola fondamentale.** Una timbratura finale può spiegare più lacune.
Ogni chiusura deve indicare quali entità la giustificano. Una lacuna coperta
esce dalle segnalazioni da approfondire e rimane consultabile per audit.
La riconciliazione non aggiunge, elimina o corregge timbrature.

## Tre decisioni indipendenti

1. Il merge delle osservazioni determina quali eventi esistono in Effective.
   Solo eventi finali attivi e `READY` con decisione `added`, `updated` o
   `confirmed` possono fornire nuove prove AI dopo il controllo delle collisioni.
   `protected` conserva eventuali prove indipendenti. `global_conflict`,
   `ambiguous` e `unresolved` non forniscono nuove prove.
2. La riconciliazione valuta ogni gap sulla stessa pagina. Lo stato del gap
   non esclude un evento valido dall'abbinamento. Filtri e regole di conteggio
   si applicano separatamente.
3. La qualità della pagina dipende anche dalle altre lacune, dalle verifiche
   del parser e dalle revisioni manuali. Una pagina può restare parziale
   anche quando l'entrata è stata recuperata.

## Stati pubblicati

| Stato | Significato operativo |
|---|---|
| `OPEN` | Evidenza insufficiente. La diagnostica assegna categoria e priorità. |
| `RESOLVED` | Prova diretta o revisione di pagina soddisfatta. |
| `COVERED` | Prova indiretta verificata. Escludere dalle lacune residue. |
| `REDUNDANT` | Integrazione ridondante rispetto a dati già presenti. |
| `CONFLICTING` | Conflitto da conservare. Blocca la chiusura automatica della pagina. |
| `NOT_REVIEWABLE` | Segnalazione fuori dal perimetro di revisione. |

Per le lacune semantiche residue selezionare `status == OPEN`. Usare
`classify_gaps` per l'eventuale filtro di priorità. Evitare di sottrarre
semplicemente i RESOLVED dal totale. Gli errori di estrazione dei documenti
privi di pagine richiedono un controllo separato.

## Come si dimostra la copertura

| Metodo in `resolution_method` | Condizione |
|---|---|
| `unique_ai_clock` | Un solo evento finale compatibile con l'orario e con gli indizi di verso o calendario. Deve esistere una riga identificata nel candidato. |
| `same_punch_alias` | Più prove dirette indicano lo stesso evento sulla stessa riga, con orario e riferimenti ai token compatibili. |
| `ai_row_date` | Un evento riconosciuto sulla riga permette di stabilire una sola data coerente con le altre evidenze. |
| `consistent_ai_month` | In assenza di entità periodo, un periodo AI esplicito o almeno due date AI distinte concordano con il calendario disponibile sulla pagina. |

Il collegamento alla riga è temporaneo. Le entità pubblicate mantengono
identità, coordinate e provenienza originali. `resolved_by` elenca gli ID
delle entità testimoni e `resolution_origin` registra la provenienza.
Le prove vengono raccolte prima della chiusura delle dipendenze. Si chiude
prima il periodo, poi la data e infine la timbratura, quando richiesto dai
rispettivi `depends_on`. Cicli o riferimenti mancanti bloccano la catena.
La prova indiretta viene ricalcolata a ogni rivalutazione e può decadere.

**Esempio.** Una riga contiene un'entrata alle 08:15 senza data leggibile.
L'AI identifica un'unica entrata compatibile il 15 marzo e il periodo di
marzo è confermato. La data della riga e le segnalazioni equivalenti
dell'entrata possono essere coperte dallo stesso evento. L'uscita resta
indipendente. Due entrate indistinguibili su giorni diversi richiedono
ulteriori elementi. Un verso dedotto per alternanza da solo non prova un
verso sconosciuto. Se la prova AI dell’evento o la provenienza del verso indica
`page_alternation`, il merge non considera il verso documentato. Due date finali incompatibili sulla stessa riga impediscono la propagazione.

## Prove aggiuntive in v4

| Metodo | Prova richiesta |
|---|---|
| `ai_semantic_match` | Data e orario individuano un solo evento finale anche senza riferimenti di riga. |
| `ai_propagated_date` | Una prima associazione univoca stabilisce la data di riga e distingue un secondo evento tra giorni diversi. |
| `ai_revised_time`, `ai_revised_date`, `ai_revised_direction` | La riga fisica e lo storico della modifica AI collegano il valore precedente a quello finale. Gli altri due attributi coincidono. |
| `ai_superseded_conflict` | Una sola alternativa compatibile con la data e l’orario, con data completa e verso osservati. Per un verso discordante è necessaria anche la stessa riga fisica. |
| `ai_verified_calendar` | La data esplicita concorda con il giorno e con le altre date disponibili, anche se il parser segnala un giorno della settimana incoerente. |

I metodi di revisione e superamento dei conflitti richiedono data e verso
osservati. Restano tracciati in `diagnostics.superseded_evidence` anche
quando la pagina è completa. Explorer, riepilogo e consegna leggono gli
stati pubblicati. La selezione iniziale dei batch resta invariata.
Per confrontare v3 e v4 sullo stesso input conservare i due report e
confrontare gli eventi READY per identità e valori, i metodi di copertura,
le priorità residue e le pagine ancora da verificare. Un totale READY
invariato da solo non garantisce l’identità delle timbrature.

## Verifica e aggiornamento

Il contratto è versionato con `merge_algorithm=10` e, in presenza di input AI,
`ai_gap_policy=ai-gap-v4`. Per applicarlo a un lotto con Parsed aggiornato
e osservazioni salvate compatibili, eseguire dalla radice del progetto

```powershell
python src/scripts/merge_integrations.py --run "runs/Blocco 2-input" --lot LATINA
```

Il comando pubblica una generazione Effective. Verificare nel suo
`merge_report.json` i campi `gap_states`, `gap_resolution.newly_covered`,
`gap_resolution.methods`, `diagnostics.priorities` e `review_required`.
Per il dettaglio consultare `gap_report.jsonl`. Il confronto usa Parsed
come base. Il numero di gap coperti non misura le nuove timbrature.
Prima di una nuova consegna riallineare Filtered alla generazione pubblicata.
Il merge non riscrive le consegne esistenti.

## Rigenerare solo i riepiloghi

Le nuove pubblicazioni Parsed ed Effective includono automaticamente il
riepilogo v2. Per aggiornare le sole generazioni attive già esistenti o
ricostruire il totale del blocco, a pipeline conclusa eseguire

```powershell
python src/scripts/rebuild_gap_summary.py --run "runs/Blocco 2-input"
```

Il comando segue esclusivamente gli ID nei manifest attivi. Per un riepilogo
vecchio prepara una nuova generazione verificata, copiando gli altri file
senza ricalcolare OCR, parser, merge, filtro o conteggi. Serve spazio per
le copie. Conserva la provenienza di Parsed e riallinea Filtered solo se
puntava all'Effective di partenza. Le generazioni storiche restano intatte.
Una seconda esecuzione riusa le generazioni già aggiornate. Le copie v2
esterne riconosciute nelle cartelle di fase vengono rimosse dopo il successo.

| Percorso | Contenuto v2 |
|---|---|
| `<lotto>/artifacts/parsed/generations/<id>/gap_summary.json` | Stato prima delle integrazioni |
| `<lotto>/artifacts/effective/generations/<id>/gap_summary.json` | Stato finale, decisioni AI, confronto con Parsed |
| `<blocco>/gap_summary.json` | Totali per fase e dettaglio dei lotti |

Il campo `generation` in ciascun `run_manifest.json` indica l'ID attivo.
Con `--lot LATINA` si aggiornano solo i riferimenti del lotto. Il riepilogo
di blocco si aggiorna soltanto con una selezione completa riuscita. In caso
di errore il comando restituisce 1 e conserva i risultati dei lotti riusciti.
Usare `--json` per l'esito strutturato, `--verbose` per i log diagnostici.
Ripetere il comando dopo un cambio delle generazioni indicate nei riepiloghi.

`coverage` conta i documenti canonici e gli eventi READY. `residual` include
tutti i gap OPEN. `delivery` calcola l'unione critica e alta, deduplicando
pagine, documenti e dipendenti. Include anche i file con errori di estrazione privi di eventi READY.
Il riepilogo non modifica la consegna. Per ogni lotto si usa il campo `source_employee`,
escludendo gli identificativi vuoti e riportando le pagine senza dipendente
in `pages_without_employee`. I totali del blocco sommano i lotti separatamente.
In `comparison`, i campi gaps, pages, documents ed employees si riferiscono
all'unione critica e alta. Il delta è Effective meno Parsed.

Codice di riferimento in `src/core/semantic/` — `gap_evidence.py` verifica
i candidati, `gap_coverage.py` raccoglie le prove indirette, `ai_quality.py`
risolve le dipendenze e `quality_report.py` misura le transizioni.
