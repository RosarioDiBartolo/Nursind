# Explorer · perimetro e contratti

Censimento A sul checkout 8009e71 e sul submodule Explorer. Il rilascio richiede verifica separata.

| Percorso e consumatore | Decisione |
| --- | --- |
| Proiezioni SQLite Effective, Parsed e preview → query, gruppi, filtri, Inspector | B conserva page_state.v2. Ritirare derivazione da gap, CASE SQL, alias dei filtri e inferenze dai conteggi. |
| Categorie → sidebar | B usa una richiesta a faccette con selezione multipla. Eliminare la seconda richiesta e il ramo per server precedenti. |
| Migrazione e audit shadow → confronto preattivazione | Isolare la lettura delle classificazioni storiche fino al ritiro dei confronti e delle copie da migrare. |
| Storico analisi e diagnostica → consultazione | B sgancia la lettura dal recupero. Conservare revisioni, ricevute, fonti AI e manuali. La proposta richiede idoneità, l’applicazione richiede anche verifica della proposta e della revisione. |
| PDF originale, layout Extract e contesto congelato → documento, miniature, storico e diagnostica | C conserva le prove originali, unifica verifica e identità, elimina la rotazione implicita. |
| Parser, composizione, eventi e ricevute sigillate | Conservare per riproducibilità, pubblicazione e rollback. I lettori operativi dipendono ancora dagli artefatti. |

Il PDF originale è identificato da SHA e pagina fisica. Una lettura è un’estrazione identificata. L’interpretazione collega il parser alle letture usate. Il risultato attuale è la versione canonica. Una proposta resta distinta fino alla pubblicazione. Una revisione registra esito e perimetro. Un recupero può produrre una lettura, una proposta o una modifica applicata.

Restano proposti D (Inspector unico), E (confronto esteso), F (inventario dei produttori e ritiro degli strumenti superati) e G (verifica del rilascio).
