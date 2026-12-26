# Parser 1.1.9 — cartellino con giorno/mese e weekday tra parentesi

## Regola strutturale

Non si classifica per nome del software o dell'ente. Una riga come
`03/10 (ma) E13.24(84) U20.28(84)` richiede un titolo mensile esplicito
(`Cartellino del mese di OTTOBRE 2023`), intestazione Data/Timbrature,
una corsia giorno fisicamente coerente e almeno tre date/weekday
concordanti, con una coppia consecutiva. Data di stampa, nome file e
calendario da soli non autorizzano l'anno. Un eventuale range in testa
non deve contraddire il mese. Le date duplicate o in conflitto non
sono attribuite agli orari.

Il giorno e mese già stampati possono sopravvivere a un weekday OCR
deteriorato (`12/10 (8i)`) soltanto se esistono entrambi i vicini
consecutivi, espliciti e concordanti, con geometria coerente. Non si
inferisce il numero di giorno mancante. I casi senza periodo,
clipped, senza sufficiente evidenza e privi di E/U restano HOLD.

## Timbrature e gap

Gli orari validi `HH:MM`, `HH.MM`, `HH,MM` richiedono un E/U esplicito,
anche se separato e fisicamente adiacente. I codici `/003` e `(84)`
sono accessori, mantenuti nel raw token; non diventano altri orari.
Durate, codici giustificativi e orari senza direzione non sono timbri.
Non correggere un carattere ambiguo nel verso: `UJ02.49/003(84)` rimane
un gap `unrecognized_punch_lexeme` con bbox e token originali.

## Evidenze e pubblicazione

Da due fonti/layout congelati: 30/30 timbrature native e 33/34 OCR
verificate visivamente, zero extra, una lettura malformata rimasta gap.
Replay di entrambi i documenti completo: +63 eventi READY, nessun ID
precedente perso o valore cambiato, 53 pagine di controllo Parsed
identiche, identità/valori/ancore canoniche Effective invariati,
5 fonti esistenti e revisioni manuali conservate. Non servono nuove
letture OCR. Il test indipendente su 62 pagine riproduce questi +63;
le 22 timbrature recuperabili mediante rotazione sono separate, e i
controlli degradati o tagliati non vengono forzati.

Scansione della famiglia su tutte 72.590 pagine dei due blocchi: 7
pagine in 2 documenti di Ragusa (Blocco 1), nessuna nel Blocco 2. Le
altre cinque pagine p10–14 hanno già 205 timbrature READY; il replay
non protetto sostituirebbe 56 ID su quattro pagine e proporrebbe 63
nuovi ID non verificati (solo +7 netti). Tutte e cinque restano HOLD
con digest di origine, inclusa p13 che non cambia. Le due pagine
validate conservano le 63 nuove timbrature in diagnostica. Report
`short-date-cartellino-scope-v1.json`, `short-date-cartellino-family-replay-v1.json`
e `short-date-cartellino-protected-sample-guard-v1.json` sotto il
percorso diagnostico locale `no-rows-audit`.

D9 selector `short_date_cartellino.v1` (1.1.8→1.1.9); transizioni
composte `continuation_short_date.v1` (1.1.7),
`lecco_continuation_short_date.v1` (1.1.6),
`d11_lecco_continuation_short_date.v1` (1.1.5). Nessuna dichiarazione
di compatibilità implicita. Per ogni nuova timbratura READY si richiede
`hold.additions`: fonte/layout, ID esatto, timestamp, ora, verso ed hash
ancora. Non si accetta il solo conteggio: exact identities verificate
prima e dopo la ricomposizione atomica, con ogni precedente READY e
fonte invariati, e date corrette solo con le prove della patch 1.1.8.

I candidati restano diagnostici; nessuna configurazione di lotto
modificata, nessuna promozione operativa. Per i lotti misti o con overlay
serve prova d'origine e replay completo prima della pubblicazione.
Test `tests/test_short_date_cartellino.py` include la CLI Parse vera
su SQLite isolato, verifica di nuovi ID e rollback su ancora discordante.
