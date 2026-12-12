# BUG-05: stesso contratto ancorato per ogni ingresso AI

Verifica sul main di partenza `986b43b`.

Il test di riproduzione ha confermato che un evento nuovo senza posizione
verificabile era accettato sia da Validate/Ingest diretti sia dalla CLI AI in
modalita strict. Collect gia imponeva semantic-anchored-v1. Le prove sono
sintetiche e non dimostrano incidenti sui lotti operativi.

La correzione e nel servizio di submission condiviso: per origin ai_integration,
anchored_contract e sempre attivo anche se il chiamante passa False. Riusa la
canonicalizzazione, il controllo di revisione corrente e require_anchor gia
presenti. Non viene introdotto un validatore CLI separato.

La validita semantica resta nel validatore esistente; require_anchor verifica
separatamente la posizione senza dedurla dalla plausibilita dell'orario.
L'evidenza di un candidato localizzato o la data di una riga fisica possono
fornire un ancoraggio ereditato. Un evento non rilevato richiede coordinate
esplicite. Un CSV privo di layout verificabile non puo creare nuove entita AI.
Gli ancoraggi CSV sono nel layout upright, non nelle coordinate PDF ruotate.

Le osservazioni JSON restano indipendenti dalla materializzazione: coordinate
PDF con digest sorgente richiedono identita PDF ma non geometria OCR; coordinate
layout richiedono il layout verificato. I test coprono questa distinzione. Non
sono state cambiate le regole di riconciliazione dopo modifiche OCR (BUG-07).

L'origine manual_integration resta riservata alla scelta esplicita dell'operatore
umano e mantiene il precedente contratto manuale. I test legacy senza geometria
la dichiarano ora esplicitamente; i 18 casi di grafo AI con ancoraggi restano
sull'origine AI, e nuovi test ne verificano il rifiuto senza layout. Nessuno
storico accettato viene modificato o invalidato retroattivamente.

Nessun nuovo flag o cambiamento del formato stdout. Errori di ancoraggio sono
rifiuti INVALID nel report esistente; partial ingest e strict mantengono le
regole di persistenza e i codici di uscita. Progress e heartbeat sono quelli del
workflow condiviso. Discovery eseguita per anchor, spatial, coordinate_space e
helper esistenti prima della modifica; nessun nuovo helper di produzione.


## Validazione

99 test passati nella suite mirata: ammissione AI, integrita downstream,
dipendenze, autonomia parsed, osservazioni, autorizzazioni, review distribuita,
pipeline semantica, CLI diretto, output e progress logging, contratto ancorato.
Un ulteriore test semantico aggiunto durante l'esecuzione e stato eseguito
separatamente e passato: un ancoraggio valido non autorizza un valore in
contraddizione con il candidato. Totale: 100 casi passati.

Coperti Validate/Ingest/Collect, esplicito opt-out False, origine umana,
ancoraggio ereditato, nessun layout, coordinate PDF e layout, CLI normale,
verbose e JSON, strict e avanzamento su stderr. I test condivisi del progress
verificano heartbeat durante stallo, fallimenti ed esiti parziali. Ruff sui
file Python modificati e git diff --check passati. Warning preesistente fitz.
Suite completa e regressione su lotti reali non eseguite. Nessun dato operativo,
storico accettato, commit o pubblicazione modificato da questa esecuzione.
