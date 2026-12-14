# ai-gap-v6 — riconciliazione per riga

Il merge Effective conserva tutte le entità e il contesto Parsed. Il nuovo
riconciliatore interviene dopo le prove v5 e prima della verifica delle
dipendenze. Non cambia il contratto AI né gli algoritmi di pairing.

- Spazio: confronta bounding box AI e righe solo nel layout verificato, con
  rotazione normalizzata, sovrapposizione orizzontale e tolleranza verticale
  limitata. Una bbox incoerente non autorizza un'associazione.
- Tempo: interseca le date compatibili con **tutti** gli orari documentati
  nella riga. Conta anche i READY concorrenti non accettati dall'AI.
- Struttura: conserva le molteplicità, riconosce alias di token e record di
  movimento e può spiegare una data o un verso isolato nel movement_list
  soltanto sulla riga fisica immediatamente adiacente.
- Propagazione: usa i testimoni accettati, senza ipotesi circolari, per
  coprire le lacune correlate. Nelle righe parziali un orario mancante
  resta aperto: la propagazione richiede una data stampata o una posizione
  indipendente. Il risolutore esistente verifica iterativamente le dipendenze;
  un periodo vuoto
  non è indispensabile se tutti i testimoni hanno una data AI esplicita.
- Le date o direzioni contrarie, le alternative, le occorrenze concorrenti,
  gli eventi esclusi e i versi inferiti non sono nuove prove v6.
  I gap attesi senza orario restano aperti.
- Ogni nuova copertura conserva resolution_method, resolved_by e row_proof
  (riga, eventuale frammento, data, orari e testimoni). Le prove sono
  ricalcolate a ogni merge. I riepiloghi e le consegne continuano a usare
  il comune classificatore delle lacune residue.

Il matching globale fra più righe, la continuità fra pagine, i calendari
avanzati e la riammissione delle osservazioni restano fuori da v6.

## Verifica

Prima di rigenerare Effective, dalla radice del repository:

    python -m pytest tests/test_gap_v4.py tests/test_gap_v5.py tests/test_gap_v6.py tests/test_gap_coverage.py tests/test_gap_summary.py
    python src/scripts/benchmark_gap_v6.py --run "runs/ai-review-blocco-2" --lot BENEVENTO --json

Il benchmark legge la generazione Effective v5 attiva e le decisioni
pubblicate, ricalcola v6 in memoria, confronta categorie e priorità, e
verifica l'identità delle entità e delle evidenze. Non modifica gli
artefatti; il risultato reale dipende dai dati locali. Per gli altri
lotti indicare il run effettivo e omettere --lot per tutti.

Dopo la verifica usare il normale merge_integrations.py. L'incremento
dell'algoritmo di merge invalida la generazione precedente; non serve
rieseguire OCR o parsing.
