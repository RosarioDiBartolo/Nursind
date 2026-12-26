# Parser 1.1.8 — continuazioni E/U e giorni erronei

## Causa e correzione

Il fallback per una data deteriorata poteva interpretare `E14:14` come
una data «14» se il calendario confermava un giorno della settimana che
terminava con E. Lo stesso vale per U. Il numero di un'ora non può mai
essere un giorno: il prefisso E/U di un orario viene riconosciuto prima
che intervenga la normalizzazione delle date.

La data di una timbratura ormai priva di giorno non viene semplicemente
copiata da quella precedente:

- Una data esplicita nella corsia sinistra e sulla stessa baseline prevale
  sull'ordine OCR (anche se la linea del giorno viene letta dopo gli orari).
- Una vera continuazione E/U viene ancorata al giorno precedente soltanto
  con due giornate consecutive, una corsia giorno osservata, prossimità
  verticale e allineamento agli orari delle righe di riferimento. Sono ammessi
  codici brevi e accessori solo quando fisicamente adiacenti al timbro.
- Riepiloghi, durate senza E/U, geometrie ambigue e giornate prive di
  prova sufficiente non determinano date. Il gap
  `continuation_date_unproven` conserva l'orario osservato e il motivo.
  Non ricostruire una parte fisicamente assente del documento.

## D9: versione, transizione, identità

Versioni 1.1.5 / 1.1.6 / 1.1.7 verso 1.1.8 richiedono rispettivamente
`d11_lecco_continuation_day.v1`, `lecco_continuation_day.v1`,
`continuation_hour_as_day.v1`. Sono selettori conservativi per pagina,
non dichiarazioni automatiche di equivalenza tra generazioni.

La selezione di un orario senza giorno è necessaria, ma non autorizza una
modifica. La promozione di una patch data dichiarata senza guardia è
bloccata. La guardia `hold.date_changes` contiene, per pagina, digest di
fonte e layout e, per ID evento parser READY, timestamp esatto precedente
ed atteso (solo data diversa), ora, verso ed hash dell'ancora fisica. Solo
queste variazioni possono essere accettate. Le prove sono controllate
prima e dopo la ricomposizione nella stessa transazione; nessuna fonte,
ID, valore READY non dichiarato o revisione esistente viene sacrificata.
Le pagine che richiedono una migrazione di un ID AI già corretto devono
rimanere esplicitamente in `hold.pages`, con origin e contenuto originali.

Il guard non autorizza il passaggio da origini miste non provate né un
nuovo OCR: un piano con tali precondizioni non verificabili resta bloccato.
Le prove selettive per i singoli lotti vanno generate dallo snapshot reale;
non impostare una dichiarazione globale da un audit di sospetti.

## Risultati offline, 26 dicembre 2026

- 690 pagine sospette di entrambi i blocchi, 2.403 eventi candidati; il
  selettore raggiunge tutte le 690, inclusi due layout con overlay OCR
  già approvato (digest finale identico). Questo non prova che tutti gli eventi
  sospetti abbiano una data errata, né che possano essere corretti.
- Replay di 36 pagine/documenti: 22/22 correzioni note con stesso ID parser
  e stessa ancora fisica; 858/858 attese indipendenti blind in 24 pagine.
  Un'AI precedente già corretta può essere sostituita da un parser ora
  corretto: quattro ID su due pagine da isolare prima di ogni pubblicazione.
- Tutti i 39 cambi di data Effective sono stati validati, 22 visivi
  iniziali, 4 blind gold, 13 ulteriori con verifica visiva indipendente.
  35 cambi su 12 pagine possono essere candidati a prova puntuale; le
  altre 4 correzioni su 2 pagine restano HOLD per conservare gli ID AI.
  La promozione resta sospesa finché l'intero delta del lotto non è
  esatto e protetto.

Test: `tests/test_continuation_hour_as_day.py` include la CLI Parse
Documents su SQLite isolato, controllo di fonti/manuali e pagina di
controllo, rollback per date e fonti discordanti, perdita d'identità e
assenza di dichiarazione protetta. Report diagnostici nel percorso locale
`runs/diagnostics/adaptive-coverage-20261226/continuation-day-*`.
Nessun dato operativo è stato modificato dal replay.
