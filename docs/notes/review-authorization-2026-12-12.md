# BUG-04 / BUG-06: autorizzazione condivisa

I test prima della correzione riproducono quattro fallimenti: una pagina chiusa
manualmente accetta ancora il vecchio CSV (sia AI sia umano), una pagina parser
COMPLETE riaperta non compare nello snapshot, e una pagina chiusa accetta nuove
osservazioni JSON. I test usano esclusivamente PDF e artefatti sintetici.

La politica condivisa valuta l'ultima decisione manuale attiva sulla revisione
corrente. Senza override resta la regola del parser. Una decisione obsoleta non
concede permessi. Lo stato originale del parser rimane nel contesto; lo stato
usato per ammettere proposte viene esposto in review_policy. Il controllo della
sorgente e del perimetro del batch rimane obbligatorio nei percorsi esistenti.

Una riapertura permette aggiunte verificabili, senza modificare o cancellare
entita protette. Sulle pagine parser chiuse il catalogo resta congelato: sono
utilizzabili row-date/new-event con ancoraggi espliciti, oppure osservazioni JSON.
Non vengono ricostruite lacune o coordinate mancanti. Il nuovo motore correttivo
non fa parte di questo intervento.

Le aggiunte accettate con override registrano una ricevuta server-side
review_authorization con ID decisione, revisione pagina e digest PDF. La
successiva chiusura/reset blocca nuove proposte senza revocare quelle accettate;
la ricevuta non autorizza replay su una diversa revisione canonica. I CSV non
possono fornire questa ricevuta. I normali controlli semantici, dipendenze e
protezione degli eventi restano nel validatore esistente. MERGE_ALGORITHM sale
a 4 per invalidare il riuso dei risultati con le regole precedenti.

Nessun nuovo comando o flag; stdout normale, verbose e JSON invariati.
La politica usa track_progress a INFO; i workflow conservano heartbeat e
riepiloghi del contesto condiviso. Nessun lotto operativo modificato.

## Verifica

96 test passati: autorizzazione, classificazioni, osservazioni, review e batch
distribuiti, pipeline semantica, dipendenze, integrita downstream, CLI diretto
e progress logging (inclusi stdout normale/verbose/JSON, attese e fallimenti
parziali). Dopo l'ultimo rafforzamento del test sulla revisione canonica, i
4 test di autorizzazione sono stati rieseguiti e passati. Ruff sui moduli
Python modificati e git diff --check passati. Suite completa e verifica su
lotti operativi non eseguite. Warning preesistente: deprecazione import fitz.

Dopo un cambiamento dello storico, eseguire Merge Integrations e Filter Events
prima dei conteggi. Il nuovo algoritmo di merge rigenera la pubblicazione senza
modificare le generazioni precedenti; non serve rifare OCR/parsing per cambiare
l'autorizzazione di una pagina.
