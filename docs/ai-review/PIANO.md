# Review AI dei due blocchi · piano operativo 1.0

**Obiettivo** — Ricostruire le timbrature che mancano, verificare quelle presenti e misurare la copertura separatamente per Blocco 1 e Blocco 2. Una pagina si conta una volta per PDF e numero originale, conservando tutti i riferimenti di consegna.

**Stato iniziale** — Preparazione locale. Il recupero deterministico mantiene il proprio piano, le risorse e i checkpoint. Nessuna nuova lettura, trasmissione, modifica degli stati o pubblicazione è implicita in questo documento. Le fasi seguenti specificano il lavoro da eseguire. I controlli mancanti devono essere provati prima dell'uso su documenti reali.

[Contratto e prompt](CONTRATTO.md) · [Schema della lettura](trascrizione.schema.json) · [Esempio sintetico](esempio.json) · [Proiezione v2 di esempio](esempio.observations.json)

## 1. Preparare una sola selezione per entrambi i blocchi

Usare una directory locale per campagna sotto `runs/diagnostics/`, separata dal recupero in corso. Riutilizzare gli artefatti conclusi e verificati. Non riaprire i giornali dei worker, sospendere processi, duplicare il batch documentale o copiare l'intero Workspace. Se manca un risultato del recupero, registrarlo come pendente. Avanzare sulle altre pagine.

| Fase e responsabile | Operazione | Uscita verificabile |
|---|---|---|
| R0 · coordinatore | Fissare versione di codice, prompt e schema, revisione, manifest dei due blocchi e impronte degli input. Verificare che ogni riferimento sia rappresentato anche se uno stadio manca. | `manifest.json` e indice locale per riferimento, totali riconciliati per blocco |
| R1 · storico | Ricostruire gli alias, controllare le esposizioni e separare pagine protette e sospese. Partire contemporaneamente dagli archivi B2 e dalle sorgenti staccate B1. | Ricevuta dello storico, motivi e conteggi per canale, blocco e lotto |
| R2 · selezione | Calcolare i motivi P0–P4, assegnare una quota primaria per pagina, salvare tutte le altre motivazioni. Riservare il campione indipendente prima di calibrare le soglie. | `selection.jsonl`, popolazione, seme, quote coperte e mancanti, nessun invio |
| R3 · preparazione | Provare mascheramento, orientamento, legenda, ritagli e ritorno alle coordinate originali. Simulare ammissione, blocchi e ripresa su dati sintetici. | Rapporto di prova e decisione esplicita sul primo lotto |
| R4 · lettore | Solo dopo ammissione, acquisire la trascrizione integrale indipendente e sigillarla prima di mostrare le evidenze. | Ricevuta di esposizione, trascrizione e osservazioni v2 diagnostiche |
| R5 · confronto | Confrontare con Effective corrente e fonti salvate, verificare le differenze localmente, ricostruire la copertura. | `comparison.json` per pagina, resoconto prima/dopo su copia, conflitti e motivi |
| R6 · decisione | Valutare il pilota per blocco, estendere per famiglia, ricalcolare i residui. Pubblicazione distinta e subordinata ai controlli del §5. | `summary.json` e riepilogo leggibile per blocco e lotto |

I nomi indicano ruoli logici. Conservare il manifest e le ricevute già disponibili e indicizzarli per impronta. I nomi degli output sono proposti per la campagna, non comandi già implementati.

### Fonti da riutilizzare

- **Universo** — Manifest, selettori OP-B1 e OP-B3, indice documentale E2 e checkpoint conclusi E2-W. OP-B1/B3 sono fasi del recupero e includono entrambi i blocchi. Distinguere il loro stato di lavoro dallo stato canonico della pagina. Confrontare le assegnazioni di Extract, Parsed ed Effective con il manifest corrente.
- **Rischio** — Audit delle richieste, geometria alla stessa revisione della pagina, `analysis_expectations.evaluate_page`, ricerche E1, righe e posizioni senza ricerca, `gap_evidence`, `delivery_counts`, ancore e condizioni di blocco. Cercare anche righe intere saltate dal parser. Un'area mai cercata rimane ignota.
- **Riscontri** — Nativo, OCR pubblicato, Medium salvato, anteprime del parser, letture regionali e decisioni già validate. Verificare SHA del PDF, pagina, versione, ricevuta, orientamento, coordinate e singola occorrenza. Un file presente non prova la compatibilità. Deduplicare le letture della stessa origine. Evitare nuovo OCR e seconde esecuzioni del piano esistente.
- **Identità** — `integration.review_page_identity.physical_page` e `unique_pages` per SHA PDF e pagina originale. Conservare lotto, documento, ref, digest, revisione parser e dipendenze per ogni alias. Contenuto visivamente simile in PDF diversi richiede verifica separata. Identità ambigua o incompatibile in sospeso. Applicare la protezione più restrittiva su tutti gli alias, inclusi quelli tra blocchi.

## 2. Separare rischio e ammissibilità

Rilevare il rischio su tutto il patrimonio, comprese READY, pagine senza gap o senza eventi, stadi mancanti e classificazioni dubbie. Tenere le pagine protette nella sola rendicontazione con le evidenze già acquisite. Nessun filtro sul solo tipo di pagina. Nessuna modifica di READY per far entrare una pagina nella coda.

**Prima di riservare una pagina**, usare l'inventario descritto in `docs/review_history_inventory.md`. Riconciliare fonti attive, inattive e staccate, storico canonico, archivi, decisioni manuali, esclusioni, invii, revisioni parziali e ricevute successive, anche fuori dal Workspace. Distinguere un pacchetto preparato da un invio effettivo. Una ricevuta incerta resta sospesa. Per ogni fonte mancante registrare che prova recuperare e dove.

| Evidenza | Trattamento |
|---|---|
| Almeno una review o esposizione precedente, anche parziale | `PROTECTED` su tutti gli alias. Conservare dati e sintomi, nessuna nuova lettura |
| Storico incompleto, invio incerto, identità o sigillo discordante | `HOLD` con motivo. Riprendere dalla prova mancante |
| Nessuna intersezione nell'inventario circoscritto | Ammessa la sola diagnosi. Non promuovere a storico verificato |
| Inventario completo attestato e nessuna intersezione | Candidata ai controlli operativi correnti, senza autorizzazione automatica |

**Condizioni di avvio su dati reali**

1. Verificare `ReviewInventory.seal` su entrambe le tabelle esaurite alla stessa revisione e su catalogo indipendente completo. Deve coprire `distributed_review`, `api_review`, `legacy_manual_review`, `diagnostic_exposures` e `unknown_dispatch`. Usare `ReviewHistory.admit` per la selezione. Se manca l'attestazione di un canale, il controllo globale resta chiuso. Nessun azzeramento manuale degli stati incerti.
2. Dimostrare il collegamento effettivo ai controlli in `docs/review_campaign_exclusion.md`. Il selettore `workspace_review.select_review` richiede REVIEW_REQUIRED e idoneità operativa. Per le READY serve un percorso di verifica esplicitamente ammesso e testato. Fino ad allora restano diagnostiche.
3. Verificare che campagna, modalità di lettura e destinatario siano autorizzati. Coordinare una prenotazione esclusiva per identità fisica con gli altri produttori. Se non è possibile far rispettare l'esclusione reciproca, limitarsi alla preparazione. Nessuna ripartenza implicita di Terra.
4. Subito prima dell'export e dell'invio, sotto la relativa esclusione, verificare revisione, ricevute, storico e `require_admitted` sull'intero pacchetto con `review_export` e `review_dispatch`. Se cambia un alias, ricostruire la selezione. Mai eliminare una pagina da un pacchetto già calcolato.
5. Condividere solo un'immagine mascherata, con ID opaco, senza metadati identificativi o testo nascosto. Verificare localmente che restino leggibili giorno, periodo, legenda, segni e bordi. Evitare altre persone e pagine adiacenti non ammesse. Se il mascheramento toglie prove necessarie, sospendere. Registrare la prima esposizione prima dell'invio e riconciliarne la ricevuta. Nessun reinvio automatico.

## 3. Scegliere le pagine

Unire i motivi con OR. Per ogni occorrenza sospetta indicare fonte e posizione oppure motivo di mancata localizzazione. Assegnare la prima classe applicabile. Una segnalazione non equivale a una timbratura persa.

| Classe | Criteri iniziali | Verifica prioritaria |
|---|---|---|
| P0 · possibile pagina saltata | Zero eventi con indizi di cartellino, 1–4 eventi con tabella popolata, calendario senza righe riconosciute, molti orari ignorati, assi errati, continuazione persa o stadio assente | Ricostruire griglia e periodo. Verificare l'esito del parser aggiornato prima della lettura. Recuperare un eventuale input mancante |
| P1 · omissioni localizzabili | Almeno 3 HIGH distinti, più celle occupate senza eventi, una riga popolata mai cercata, divergenza puntuale fra fonti o evento leggibile scartato | Localizzare ogni occorrenza e sottrarre quelle già presenti anche senza box. Includere le READY nel confronto |
| P2 · densità anomala | Numero di eventi insolitamente basso rispetto a pagine confrontabili o ad aree occupate | Controllare calendario, assenze, giorni esposti e durata effettiva del periodo |
| P3 · interpretazione | Data o ora incerta, verso ambiguo, qualificatori, valori impossibili, conflitti, mezzanotte, duplicati o altra REVIEW_REQUIRED residua | Separare errore di lettura, significato e posizione. Verificare la legenda |
| P4 · controllo | Campione con probabilità nota fra le altre pagine ammissibili, incluse READY senza gap e con 0–2 HIGH | Estrarre l'intera pagina alla cieca e cercare omissioni anche fuori dalle zone note |

Per P2 usare la mediana degli eventi per giorno rappresentato in almeno tre periodi comparabili dello stesso soggetto e modello, con lo stesso tipo di tabella, su dati affidabili. In alternativa usare un gruppo omogeneo di lotto e layout e registrare il cambio di riferimento. Se giorni, mediana positiva o comparabilità mancano, segnare `NOT_COMPARABLE`. Dare precedenza a rapporti sotto 0,25, poi sotto 0,50, poi sotto 0,70 con altra evidenza. In una lista di soli movimenti i giorni visibili dipendono dall'estrazione. Preferire il confronto con le righe fisiche occupate. Ferie, assenze e mesi parziali possono spiegare il dato. Soglie di ordinamento da calibrare, mai regole di creazione di eventi.

Dentro ogni quota ordinare per blocco critico di consegna, più posizioni distinte non spiegate, più fonti indipendenti, minore densità attendibile e chiave fisica stabile. Alternare lotti e layout prima di ripetere lo stesso documento. Far precedere i casi critici alla restante coda nella propria quota. Conservare tutte le segnalazioni e il motivo dell'eventuale rinvio.

## 4. Primo lotto di 100 pagine fisiche

| Quota esclusiva | B1 | B2 |
|---|---:|---:|
| Zero eventi con contenuto | 30 | — |
| Struttura, rotazioni e continuazioni | 10 | — |
| Omissioni parziali e geometria | 10 | 15 |
| Bassa confidenza, date, versi e qualificatori | — | 20 |
| Densità anomala | — | 5 |
| Controlli di calibrazione | 5 | 5 |
| **Totale** | **55** | **45** |

Per chi rientra in più quote scegliere prima la più difficile da riempire, a parità seguire l'ordine della tabella. Assegnare gli alias condivisi al blocco con maggiore carenza relativa, una sola volta. Non colmare i vuoti con pagine protette o con quote dell'altro blocco. Mostrare il deficit e proseguire sulle quote disponibili. Le pagine non scelte restano nel piano di estensione.

- **Prima verifica** — Fra le 100, iniziare con cinque pagine per blocco, una di controllo e quattro di rischio diversificato. Controllare manualmente tutto l'output, inclusi vuoti, omessi e coordinate. Fermare la famiglia per un errore sistematico di lettura o di trasformazione. Fermare l'intera campagna per esposizione indebita, storia superata o perdita di dati.
- **Estensione** — Procedere per gruppi di dieci fino alle quote. Verificare tutte le differenze e ogni nuova proposta. Per una causa ripetuta estendere la ricerca dello stesso difetto su entrambi i blocchi, anche fuori dai lotti iniziali. Concludere P0–P3 su tutte le pagine ammissibili e rendicontare sospesi e protetti.
- **Controllo indipendente** — Separare dai dieci controlli di calibrazione un campione obiettivo di 300 pagine per blocco. Estrarre prima di calibrare, per lotto, layout, nativo/scansione e fascia di rischio residuo. Congelare gruppi per documento, seme, popolazione, probabilità di inclusione e criteri di sostituzione. Evitare sovrapposizioni fra blocchi, sviluppo, esposizioni pregresse e verifica. Se uno strato è troppo piccolo esaminarlo tutto. Dichiarare gli strati scoperti.

## 5. Confronto, ripresa e pubblicazione

Prima lettura cieca secondo il [contratto](CONTRATTO.md). Per le differenze usare anzitutto riscontri già ammessi e verifiche locali della stessa pratica. Una seconda lettura visiva indipendente richiede una modalità esplicitamente autorizzata nella medesima pratica, compatibile con le esclusioni. Se manca, conservare il dubbio. Non riaprire pagine già esposte come nuovi incarichi.

Riusare le ricevute del processo di review e i controlli di `docs/review_automation.md`. Salvare stato, tentativo, impronte, tempi e risultato per pagina. Una richiesta dall'esito incerto passa in sospeso. Una risposta identica si riusa, due risposte diverse restano prove separate. Riprendere dal primo passo incompleto. Se E2 o un operatore cambia il documento, mantenere la trascrizione storica, invalidare il confronto interessato e ricontrollare alias, dipendenze, esclusioni e revisione. Vietato attribuire alla review aggiunte già arrivate dal piano deterministico.

**Confine di scrittura** — Il pacchetto diagnostico resta fuori dall'import. Provare su copia la riconciliazione ordinaria e l'ammissione delle singole aggiunte. Verificare la continuità fra incarico autorizzato e relativa risposta, proteggendo ogni altra esposizione o intervento sopravvenuto. Se la guardia non distingue la risposta dovuta da una nuova operazione, sospendere l'import. Nessuna eccezione generica allo storico.

Prima della pubblicazione richiedere su copia le regressioni di chiusura manuale fra selezione e import, DELETE e revoca senza reinserimenti, doppio invio, pacchetto misto, troncamento e cambio di revisione. Ogni fallimento tiene bloccato il percorso interessato.

Applicare solo dopo autorizzazione, backup verificato e finestra esclusiva secondo `docs/workspace_page_state.md`. Ripetere i controlli nel writer, preservare ID, origine, molteplicità, integrazioni ed esclusioni. Ricalcolare copertura, gap e stato canonico. Rileggere da nuova connessione, verificare proiezioni, esportazioni, pairing, replay idempotente e rollback. Bloccare il gruppo per perdita, duplicazione, modifica inattesa o conflitto con interventi concorrenti.

## 6. Come giudicare il risultato

Per blocco, lotto, famiglia e classe pubblicare due prospetti distinti.

1. **Universo** — Ogni riferimento previsto ha un solo esito fra protetto, sospeso, errore, da esaminare, esaminato parziale, verificato completo, vuoto confermato, estraneo confermato. Mostrare a parte motivi sovrapposti, alias e pagine fisiche uniche. Obiettivo 100% di riferimenti rendicontati e 100% delle pagine ad alto rischio ammissibili esaminate. Esplicitare sempre le alte priorità rimaste fuori.
2. **Risultato** — Eventi prima, confermati, nuovi proposti, accettati netti, già recuperati altrove, conflitti, esistenti non ritrovati, respinti, persi, gap risolti e coperti per ID, variazioni READY, costo e tempo per pagina e per aggiunta. Richiedere zero perdite e zero duplicazioni. Separare uscite diagnostiche, simulate e realmente pubblicate.

Misurare sul campione indipendente le pagine con almeno un'omissione e il richiamo delle occorrenze leggibili (concordanze esatte uno a uno divise per occorrenze attestate dal riferimento indipendente). Misurare anche precisione delle aggiunte e ambiguità residue. Usare un riferimento verificato indipendentemente dal lettore e da Effective, coerente con le autorizzazioni. Se manca, pubblicare solo concordanza e limiti. Pesare secondo il campionamento e stimare l'incertezza tenendo conto dei documenti. Un campione di pagine apparentemente sane descrive quel perimetro. Per una stima di blocco servono anche strati a rischio e prove indipendenti compatibili per i protetti. **99,5% di richiamo per ciascun blocco è un obiettivo**. Dichiararlo dimostrato solo con limite inferiore di confidenza al 95% almeno pari al target e popolazione coperta. I 300 controlli da soli non lo garantiscono.
