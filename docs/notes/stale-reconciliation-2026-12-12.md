# BUG-07: evidenza documentale, contesto e posizione indipendenti

Base verificata: main 77949c5. Le prove precedenti alla correzione hanno
riprodotto l'invalidazione di osservazioni PDF dopo cambi del solo OCR/contesto,
la permanenza attiva di aggiunte sintetiche dopo perdita del layout e una
osservazione layout ancora pending quando la geometria non era piu verificata.
I test sono sintetici; non dimostrano incidenti sui lotti operativi.

## Regole

| Situazione | Evidenza PDF | Evidenza layout | Aggiunte effettive |
| --- | --- | --- | --- |
| PDF identico, nuovo layout verificato | Conservata pending | Richiede verifica | Sospese se ancoraggio layout obsoleto |
| PDF identico, contesto parser cambiato ma layout identico | Conservata pending | Posizione valida, contesto da verificare | Restano attive solo se semantica e dipendenze compatibili |
| Layout non piu verificabile | Conservata pending se digest PDF verificato | Richiede verifica | Nessun replay su ancoraggi layout non verificabili |
| PDF cambiato o non verificabile | Conflitto esplicito | Conflitto esplicito | Nessuna materializzazione da vecchie aggiunte attive |

source_status riporta VERIFIED, UNVERIFIED, CHANGED oppure MISSING.
VERIFIED confronta digest e identita pubblicati nel contesto canonico: questa
riconciliazione non riscarica PDF da Drive e non sostituisce la verifica dei
byte sorgente effettuata dai percorsi di acquisizione/esportazione.
spatial_status riporta VALID, UNANCHORED, LAYOUT_CHANGED, LAYOUT_UNAVAILABLE,
SOURCE_CHANGED, SOURCE_UNVERIFIED, PAGE_MISSING o UNSUPPORTED_SPACE.
context_changed confronta la revisione canonica della pagina. semantic_status
per le aggiunte e l'esito di compatibilita con parser e protezioni correnti;
per le osservazioni e pending oppure review_required. Questi esiti non provano
che l'osservazione originaria sia vera/falsa. status resta l'esito operativo.
conflict_reasons esplicita anche conflitti tra integrazioni, simultaneita e
padri irrisolti. La posizione non autorizza mai a ignorare conflitti semantici.

Per le osservazioni layout ancora valide ma con contesto cambiato,
REVIEW_CONTEXT sospende gli abbinamenti automatici. Per le osservazioni PDF
REVIEW_COORDINATES resta il comportamento: non viene inventata una trasformazione
verso il nuovo layout. Nessuna osservazione applica correzioni alle entita.

Le nuove proposte continuano a richiedere revisione corrente, autorizzazioni e
ancoraggi del contratto AI. Le integrazioni manuali/legacy gia accettate senza
ancoraggio conservano il comportamento sul contesto esatto; su un nuovo contesto
privo di prova sorgente/posizione diventano conflicting. I valori risolti dal
parser possono essere redundant, senza applicare vecchie entita. Lo storico
non viene riscritto: originali, valori, posizioni, IDs e provenienza restano.

## Pubblicazione e uso operativo

Merge algorithm 5 invalida il riuso dei risultati con regole precedenti.
Inspector e consumatori condividono il controllo di versione, oltre ai vincoli
parser/history. Un vecchio effective non e corrente solo perche i file hanno
checksum validi. Eseguire Merge Integrations e Filter Events prima di conteggi
e consegna; non serve nuovo OCR/parsing per ricalcolare lo storico corrente.
I risultati possono escludere aggiunte obsolete che richiedono verifica: leggere
merge_report.json prima di assumere invariati i conteggi. Le generazioni
precedenti restano immutabili.

La logica spaziale e condivisa fra osservazioni e integrazioni; il layout viene
hashato al massimo una volta per pagina in ciascun pass di riconciliazione.
Sono riusati controlli semantici, dipendenze e progress logging esistenti.
La riconciliazione osservazioni usa track_progress per conteggi e heartbeat;
nessun nuovo comando/flag o modifica ai contratti stdout normale/verbose/JSON.
Nessun lotto operativo modificato; il Revision Engine correttivo resta fuori
perimetro. La UI esistente espone gli esiti di candidate matching, mentre gli
esiti distinti completi sono disponibili nello snapshot e nei report canonici.


## Validazione

Prima della correzione sono stati riprodotti gli esiti errati sopra descritti;
la mancanza dei nuovi campi diagnostici faceva fallire anche le relative
asserzioni. Dopo la correzione: 128 test passati nella suite estesa, inclusi
contratti AI, autorizzazioni, osservazioni, grafi di dipendenza, pubblicazione,
CLI e logging. Altri 49 test mirati (in parte sovrapposti) hanno verificato
il controllo delle generazioni e i consumatori; 9 test finali hanno verificato
Inspector/PDF remoto e la freschezza di versione con il predicato condiviso.
Sono coperti stesso PDF con OCR/contesto cambiati, layout non sigillato, nuovo
PDF, digest assente, semantica incompatibile con posizione valida, padre non
riutilizzabile, immutabilita dello storico e determinismo del merge.

La suite CLI comprende output normale/verbose/JSON, fallimenti strict,
parziali, heartbeat durante stallo e riepiloghi. Ruff sui file Python modificati
e git diff --check passati. Warning preesistente fitz. Suite completa e verifica
su lotti operativi non eseguite. Nessun commit o pubblicazione effettuato.
