# Effective · Contratto di riconciliazione delle lacune

**Regola fondamentale.** Una timbratura finale può spiegare più lacune.
Ogni chiusura deve indicare quali entità la giustificano. Una lacuna coperta
esce dalle segnalazioni da approfondire e rimane consultabile per audit.
La riconciliazione non aggiunge, elimina o corregge timbrature.

## Tre decisioni indipendenti

1. Il merge delle osservazioni determina quali eventi esistono in Effective.
   Solo eventi finali attivi e `READY` con decisione `added`, `updated` o
   `confirmed` possono fornire nuove prove AI dopo il controllo delle collisioni.
   `protected` segnala un conflitto con un'entità protetta; `unresolved`
   indica un evento senza data completa o direzione. Le osservazioni valide
   di una pagina parziale o troncata vengono comunque materializzate, senza
   dichiarare completa la revisione.
   E e U allo stesso minuto sono ammesse. Timbrature equivalenti su pagine
   diverse non sono conflitti: tutte le evidenze rimangono in Effective e
   Filtered, anche per revisioni e storico CSV. Prima dell'abbinamento, la
   deduplicazione della storia del dipendente conserva un solo evento per
   timestamp al minuto e direzione, indipendentemente dal testo OCR. Se
   disponibile, il rappresentante proviene da una riga con entrata e uscita,
   per conservare la compatibilità con il pairing delle righe mensili.
   La copertura per file continua a contare le occorrenze documentali.
   Da ai-review-v2 ogni chiave documentale (data, orario, direzione) osservata
   e completa deve avere un evento READY nella pagina, salvo conflitto con
   un'entità protetta. Le osservazioni uguali condividono un rappresentante;
   le conferme esatte riservano le entità prima delle correzioni. Un'associazione
   non univoca non impedisce l'aggiunta del nuovo evento: i candidati originali
   rimangono intatti e sono indicati in competing_entity_ids. Questo non prova
   che tutti i candidati originali siano corretti. Un'esclusione o correzione
   protetta non viene sovrascritta. Nessun ancoraggio è obbligatorio per
   rappresentare una timbratura completa.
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
| `parser_ready` | Evento finale univoco del parser sulla riga o identificato da data e ora. |
| `parser_calendar` | Data coerente sulla riga o almeno due giornate distinte del parser nello stesso mese compatibile. |
| `inferred_ready` | Evento READY univoco con data e orario coerenti. Il verso rimane inferito e viene segnalato in diagnostica. |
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

Un periodo senza evidenze e senza dipendenze può restare aperto mentre si chiude
una timbratura già identificata da data, ora e verso espliciti. La pagina continua
a richiedere verifica. Un conflitto fra le fonti del verso impedisce di usare
l’alternanza per completare un verso sconosciuto.

La diagnostica `residual-v2` espone `operational_impact` e `date_causes`
per pagina e lotto nel Merge Report. Un orario presente solo in giornate
diverse lascia la timbratura mancante o il verso sconosciuto. Le cause di
conflitto di data sono giorno della settimana, date discordanti o data invalida.
Vedere [implementazione e confronto](ai_gap_v4.md).

## Calendario Effective v5

Il modulo `effective_calendar.py` proietta il periodo di una sola osservazione
mensile univoca su una pagina AI con stato `ok`. La proiezione è temporanea.
Non riscrive il periodo del parser, le righe o le timbrature. I giorni duplicati
sono esclusi. Le date devono essere valide, conservare il giorno numerico,
cambiare il mese o l'anno e risultare coerenti con il giorno della settimana.

La soglia scelta è di almeno cinque righe concordi e due terzi dei giorni
univoci con indicazione settimanale. Servono due date distinte confermate
da eventi READY accettati nel calendario proposto. In assenza di questo
riscontro si richiedono almeno dieci concordanze e il 90% dei giorni.
Un mese AI ambiguo, una revisione conflittuale o eventi AI accettati in
un altro mese bloccano la proiezione. Un evento READY fisicamente associato
a una riga con data differente impedisce di correggere quella riga.

| Metodo | Evidenza richiesta |
|---|---|
| `ai_calendar_date` | Eventi accettati della giornata oppure una singola entità di riga nel calendario verificato. |
| `ai_calendar_event` | Un evento READY accettato, univoco nella data corretta per orario e coerente con il verso. Senza orario serve un unico evento del verso richiesto, non inferito. |

I metodi producono `COVERED` solo dopo la verifica delle dipendenze.
Il campo `calendar_proof` del gap conserva data originale, data proposta e
fonte. Gli ID dei testimoni restano in `resolved_by`. La diagnostica conta
le prove in `superseded_evidence`. Il ricalcolo revoca le prove decadute.

### Verifica locale del 15 dicembre 2026

Blocco 2 escluso Catanzaro. Confronto con il [benchmark v4](ai_gap_v4.md)
sulle entità già materializzate. Ricalcolate due volte 2.555 pagine con lacune
nei documenti candidati, incluse 20 pagine di controllo a Latina. Verificati
hash delle entità rispetto a v4 e stabilità di gap, record e qualità.
Le pagine invariate fuori dal perimetro conservano la classificazione v4.
Le consegne sono state ricalcolate con DeliveryGaps e i fallimenti di
estrazione sui 15 lotti. Nessuna generazione attiva sostituita.

| Indicatore | v4 | v5 |
|---|---:|---:|
| OPEN | 89.772 | 76.089 |
| DATE_CONFLICT | 15.863 | 2.220 |
| Alte e critiche | 23.707 | 10.064 |
| Pagine di consegna | 2.988 | 2.796 |

Su 242 pagine modificate risultano 6.987 coperture di data e 6.696 di evento.
Roma 4 recupera 11.880 conflitti, Ravenna 1.244, Verona 485 e Lecce 34.
Le altre 40 coperture riguardano posizioni attese a bassa priorità.
Restano 62 lacune critiche. Dettagli locali in `runs/benchmark-v5/calendar.json`
e `runs/benchmark-v5/summary.json`. La suite mirata ha superato 62 test,
inclusi i casi di revoca, ambiguità, conflitto e calendario senza eventi.
La simulazione non sostituisce un merge completo a partire da Parsed.

La riconciliazione v6 estende le prove alla riga intera, alle posizioni e ai frammenti di movimento. Vedi [ai-gap-v6](ai_gap_v6.md) per i vincoli e la verifica storica.

## Verifica e aggiornamento

Il contratto è versionato con `merge_algorithm=18` e, in presenza di input AI,
`ai_gap_policy=ai-gap-v7`. Per applicarlo a un lotto con Parsed aggiornato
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
Se il solo `gap_summary.json` è mancante o ha un checksum non valido, il
recupero verifica tutti gli altri file rispetto alla ricevuta, ricalcola il
riepilogo dai documenti canonici e pubblica una nuova generazione senza
alterare quella precedente. Se anche un altro file non è integro, il recupero
si interrompe. Filtered già allineato viene riusato senza ricalcolare gli eventi.

`coverage` conta i documenti canonici e gli eventi READY. `residual` include
tutti i gap OPEN. `delivery` seleziona esclusivamente i gap OPEN con priorità
`critical` delle pagine non revisionate, deduplicando pagine, documenti e
dipendenti. Una pagina AI con stato `ok` o contrassegnata come revisionata
manualmente nell'Explorer è esclusa integralmente dalla consegna lacune,
anche se contiene ancora lacune OPEN. Una revisione AI parziale, troncata,
fallita o saltata non basta. Un'incoerenza della sorgente impedisce
l'esclusione per revisione. Il filtro non cambia stati, prove, eventi o
conteggi: la riconciliazione semantica resta indipendente. Per Effective
la selezione segue la spunta manuale corrente, anche prima di un nuovo merge;
togliere la spunta ripristina le lacune manualmente chiuse nella sola
proiezione di consegna (a meno di una revisione AI completa).
La consegna semantica usa `delivery_files` di Effective per selezionare
gli stessi file e pagine. Parsed non applica le spunte manuali.
La consegna include gli errori di estrazione e le osservazioni AI non rappresentate. Le pagine non revisionate con problemi restano segnalate; una review AI completa senza osservazioni residue esclude i soli gap del parser. I file senza eventi non sono automaticamente prova di assenze: contano lo stato di revisione e le evidenze.
Il riepilogo non modifica la consegna. Per ogni lotto si usa il campo `source_employee`,
escludendo gli identificativi vuoti e riportando le pagine senza dipendente
in `pages_without_employee`. I totali del blocco sommano i lotti separatamente.
In `comparison`, i campi gaps, pages, documents ed employees si riferiscono
all'unione critica e alta. Il delta è Effective meno Parsed.

Codice di riferimento in `src/core/semantic/` — `gap_evidence.py` verifica
i candidati, `gap_coverage.py` raccoglie le prove indirette, `ai_quality.py`
risolve le dipendenze e `quality_report.py` misura le transizioni.

## Calendario Effective v7

Vedi [ai-gap-v7](ai_gap_v7.md). Le prove spaziali o semantiche univoche con data AI esplicita possono superare un weekday errato senza modificare gli eventi; i periodi multipli sono valutati per riga.

## Copertura delle timbrature

La [copertura operativa delle osservazioni AI](event_coverage.md) è indipendente dai gap e dalla qualità semantica. Il numero di lacune non misura il numero di timbrature mancanti.
