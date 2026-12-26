# Parser 1.1.11 - date giorno/mese precedute dal weekday in colonne E/U

Una pagina con `Stampa marcature + ore del periodo 01/08/2019 - 31/08/2019`, `Giorno Ent.1 Usc.1 ... Ent.4 Usc.4`, `gio 01/08` e `Riepilogo Contatori` non e un documento meramente contabile. Le righe giornaliere possono essere invisibili al parser precedente nonostante il testo digitale corretto.

La regola richiede il range esplicito, valido e interno a un unico mese, la sequenza fisica esatta delle otto intestazioni E/U, il giorno/mese nella corsia sinistra e almeno tre giorni consecutivi con weekday concordante. Le date duplicate, fuori periodo o in conflitto non sono attribuite. Non si usa il nome dell'ente, il filename o la data di stampa. Le durate nelle colonne contabili non sono timbrature. I suffissi `+`, `$`, `*` rimangono evidenze puntuali con bbox e `qualified_punch_semantics_unverified`: non sono convertiti automaticamente in timbrature operative. Il footer da solo non autorizza piu EXCLUDED quando tali righe fisiche sono presenti.

Impatto D9: `weekday_short_date_columns.v1` per una transizione 1.1.10 -> 1.1.11 verificata; `d11_lecco_continuation_short_date_extra_o_weekday.v1` e solo l'unione esplicita dei precedenti selector, da usare con le rispettive origini e prove. I selector includono anche pagine precedentemente READY. Non si dichiara compatibilita implicita con fingerprint sconosciuti. Eventuali aggiunte READY richiedono le prove esatte per ciascuna pagina (identita, fonte, layout, data, ora, verso ed ancora); non basta il conteggio. Le revisioni manuali e AI esistenti non vengono alterate.

La verifica e il replay isolati sono diagnostici; non pubblicano il lotto e non richiedono OCR. Test sintetici: `tests/test_weekday_short_date_columns.py`.

## Replay verificato (26/12/2026, Workspace rev2159)

- 114 pagine EXCLUDED, 7 PDF: 3.469/3.469 righe e 3.503/3.503 candidati geometrici stretti (confronto esatto data/ora/verso), 73 COMPLETE e 41 PARTIAL. 119 marcatori qualificati restano gap. Nessun errore di confronto sui candidati: non equivale a verifica visiva globale.
- 8 pagine da 4 fonti estranee al holdout M5: 254 orari letterali visuali, 241 ammessi e 13 qualificati mantenuti in gap (conteggi per pagina concordanti). 29 controlli disgiunti nativi/scansione invariati; un controllo con layout mutato e stato scartato.
- Selector nel lotto Meyer: 115/842 hit (114 EXCLUDED, 1 REVIEW_REQUIRED con estrazione degradata, 0 READY); l'ultima resta UNRECOGNIZED, zero eventi nuovi. Le 25.435 identita READY e 60 fonti live sono rimaste identiche, senza pubblicazione. Le 114 pagine non avevano READY/fonti pregresse.
- Gli output diagnostici e le ricevute sono locali sotto `runs/diagnostics/adaptive-coverage-20261226/m5-holdout-v1/`, non versionati. Il replay non autorizza la promozione: occorre ammissione separata delle identita esatte e verifica post-composizione.
