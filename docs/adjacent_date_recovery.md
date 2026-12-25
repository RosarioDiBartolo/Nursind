# Recupero date da movimenti adiacenti

Il merge AI riconcilia osservazioni senza giorno nei documenti movement_list
quando due movimenti immediatamente adiacenti, datati e ordinati fisicamente,
individuano una sola data cronologicamente possibile. Sono ammesse date uguali
o consecutive, anche attraverso mese/anno. Una U isolata in testa alla pagina
può usare l'ultima E in coda alla pagina precedente dello stesso documento;
simmetricamente una E in coda può usare la prima U della pagina seguente.
Non si deduce una data da una durata tipica di turno.

La posizione dell'osservazione deve essere disponibile e coerente con l'ordine
di lettura. Non si usano le date recuperate come testimoni, direzioni inferite,
pagine AI incomplete, salti di pagina o documenti diversi. Se entrambe le date
sono possibili, la lacuna rimane aperta. Non si sovrascrivono timbrature valide
con una data inferita; non si genera una seconda timbratura già presente su
una pagina adiacente con la stessa data, orario e verso.

La decisione, le risoluzioni della data e l'evidenza AI conservano metodo e
testimoni (adjacent_movements / adjacent_page_movements). Il file originale
delle osservazioni e Parsed restano invariati. Event Coverage considera la
timbratura recuperata solo se presente in Effective come evento READY.
Le altre lacune mantengono le proprie verifiche.

Per la verifica locale, eseguire pytest tests/test_ai_adjacent_dates.py
tests/test_ai_review_apply.py tests/test_event_coverage.py prima del merge.
Il nuovo algoritmo ai-review-v4 invalida le precedenti pubblicazioni AI.

## Verifica del 25 dicembre 2026 (Workspace rev. 905)

Replay in sola lettura dei 18 documenti di Benevento contenenti tutte le
49 pagine attualmente attribuite alla strategia `adjacent`, senza pubblicare
nuovi risultati. Confronto della stessa revisione e delle due composizioni,
con tutte le altre strategie invariate:

| Metrica | Disattivata | Attivata |
| --- | ---: | ---: |
| Pagine nei documenti confrontati | 783 | 783 |
| Timbrature READY | 20.138 | 20.187 |
| Osservazioni AI non recuperate | 201 | 152 |
| Gap OPEN | 19.841 | 19.792 |

49 timbrature attribuite al recupero; nessuna timbratura sottratta e nessun
ID comune associato a una diversa data/ora/direzione. Il replay misura la
riconciliazione e l'invarianza, non la correttezza visiva indipendente delle 49
nuove date. Il campione non misura richiamo sui casi non selezionati.

Nel Blocco 1 non ci sono pagine movement_list con AI attiva (4.000
explicit_punches e 1.079 column_punches). Nel Blocco 2-input ci sono 996
pagine movement_list con AI attiva. Le 49 attribuzioni sono tutte in Benevento.
Il report puntuale e' locale in `runs/Blocco 2-input/diagnostics/adjacent-recovery-audit-20261225.json`.

Non estendere automaticamente questa regola alle tabelle mensili: ad esempio,
tra righe giornaliere datate 03/12 e 05/12, la data della riga intermedia va
prima dimostrata con geometria e ordine calendario. Controlli di regressione
aggiunti per cambio anno, notte, date ambigue, 24:00, rotazione, sovrapposizione,
duplicazione e giorno esplicitamente presente.
