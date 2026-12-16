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
