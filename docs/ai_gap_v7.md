# ai-gap-v7 — calendario per riga

M1: confronto degli orari e delle direzioni con eventi READY accettati, ignorando solo la data parser segnalata come weekday mismatch. Le coordinate sono confrontate nel layout corrente, con sovrapposizione almeno 50% della box minore. Senza posizione servono riga fisica o una segnalazione specifica della timbratura, giorno e verso univoci e nessun'altra riga con lo stesso giorno. Un errore del calendario di pagina da solo non basta. Data completa e verso devono essere osservati dall'AI; le alternative concorrenti restano aperte.

M2: propagazione della data alla stessa riga solo se tutti i testimoni concordano. M3: il periodo pagina vuoto, senza dipendenze, non blocca una prova indipendente con data completa; cicli e altri prerequisiti restano vincolanti. M4: periodi espliciti multipli non escludono una riga con date direttamente osservate; un gap di periodo vuoto è coperto solo con più mesi attestati e righe/eventi riconciliati. Nessun evento o evidenza sorgente è modificato. La copertura viene rivalutata a ogni merge.

## Verifica conclusa (M5)

    python -m pytest -q tests/test_gap_v7.py tests/test_gap_v6.py tests/test_gap_v4.py tests/test_gap_v5.py tests/test_gap_coverage.py tests/test_gap_summary.py

Il benchmark locale sulle generazioni attive v6 di BENEVENTO e CATANZARO ha rilevato rispettivamente 29 e 0 lacune chiuse, tutte EXPECTED_EVENT, nessuna lacuna critica/alta chiusa e nessuna modifica alle 150121 timbrature READY complessive. Il benchmark temporaneo è stato rimosso; il codice esatto rimane nella cronologia Git al commit 773f9efd. La priorità passa alla [copertura delle timbrature](event_coverage.md). La rigenerazione operativa esclusivamente per v7 non è stata eseguita.
