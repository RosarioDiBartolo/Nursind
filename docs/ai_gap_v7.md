# ai-gap-v7 — calendario per riga

M1: confronto degli orari e delle direzioni con eventi READY accettati, ignorando solo la data parser segnalata come weekday mismatch. Le coordinate sono confrontate nel layout corrente, con sovrapposizione almeno 50% della box minore. Senza posizione servono riga fisica o una segnalazione specifica della timbratura, giorno e verso univoci e nessun'altra riga con lo stesso giorno. Un errore del calendario di pagina da solo non basta. Data completa e verso devono essere osservati dall'AI; le alternative concorrenti restano aperte.

M2: propagazione della data alla stessa riga solo se tutti i testimoni concordano. M3: il periodo pagina vuoto, senza dipendenze, non blocca una prova indipendente con data completa; cicli e altri prerequisiti restano vincolanti. M4: periodi espliciti multipli non escludono una riga con date direttamente osservate; un gap di periodo vuoto è coperto solo con più mesi attestati e righe/eventi riconciliati. Nessun evento o evidenza sorgente è modificato. La copertura viene rivalutata a ogni merge.

M5 (sola lettura):

    python -m pytest -q tests/test_gap_v7.py tests/test_gap_v6.py tests/test_gap_v4.py tests/test_gap_v5.py tests/test_gap_coverage.py tests/test_gap_summary.py
    python src/scripts/benchmark_gap_v7.py --run "runs/Blocco 2-input" --lot BENEVENTO CATANZARO --json

Omettere --lot per tutti. Il benchmark confronta le generazioni attive (la politica di partenza è nel report) e ricalcola in memoria, senza pubblicare; verifica identità di entità e contesto, conteggi READY, categorie, priorità e nuovi metodi. Le 3492 osservazioni non materializzate sono fuori perimetro. Il merge_algorithm 17 impedisce il riuso delle vecchie prove. La rigenerazione Effective/Filtered (M6) è separata.
