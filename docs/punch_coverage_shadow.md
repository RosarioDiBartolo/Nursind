# Copertura delle timbrature, M0 e M1

Questa diagnostica usa un campione esplicito di Workspace. Legge la baseline
Parsed, la proiezione Effective disponibile e i PDF locali. Il processo non
richiama parser, OCR, servizi AI, merge, refresh o delivery. Non produce
overlay, checkpoint, correzioni o gap operativi. Un esito tecnico positivo
significa che il report e' stato pubblicato. Non certifica la pagina.

## Avvio dalla radice del checkout

```powershell
.venv/Scripts/python.exe -B src/scripts/validate_punch_coverage.py --runs runs --sample runs/diagnostics/d11-rollout-20261226/b2-ready-audit-sample.json --indices 4,5,9,13 --out runs/diagnostics/coverage-shadow-m1/four-pages.json
```

Omettere `--indices` per il campione intero, da 1 a 64 pagine per invocazione.
Usare ogni volta una destinazione JSON nuova sotto `<runs>/diagnostics`.
La pubblicazione avviene con file temporaneo e hard link sullo stesso volume
(con supporto ai link fisici), senza sovrascrivere report precedenti.
Il riepilogo breve va su stdout, avanzamento e attese su stderr, anche a
livello INFO. `--verbose` aggiunge dettagli di avanzamento. Solo `--json`
restituisce il report completo su stdout. Codici di uscita 0 per esecuzione
completa, 2 per parziale, 1 per fallimento o input non valido. Report e
riferimenti restano locali. Contengono orari e identificativi pseudonimi.

Il manifest JSON richiede un intero `revision` e una lista `records`. Per
pagina occorrono `lot`, `ref` e `source_digest` SHA-256. Indicare anche
`layout_revision` quando disponibile. Se omessa, la revisione Workspace
fissata determina il layout e il report ne conserva l'identita'. L'indice
`index` e' intero e parte per default dalla posizione zero nella lista.
`sample_id` facoltativo deve essere uno pseudonimo senza dati personali.
La selezione proietta solo questi campi. Non usare dati di riferimento per
scegliere il campione cieco. Le pagine sono indipendenti dallo stato READY,
dalle righe e dalle colonne gia' analizzate.

Il lettore apre `.workspace.sqlite` con `mode=ro` e `query_only` in una
transazione breve per pagina. Verifica revisione, pagina, sorgente e sistema
di coordinate. Un'identita' incoerente produce un errore esplicito. Usare
un nuovo manifest per una nuova revisione. Non cambiare gli ID storici.
Effective e' la proiezione salvata alla revisione indicata. Questa analisi
non ne aggiorna la policy. In assenza di proiezione il risultato e' parziale.
Il raster viene ricalcolato da `runs/sources` verificando il digest prima e
dopo il rendering. Dimensioni incompatibili o PDF indisponibile consentono
solo analisi testuale parziale. Non vengono usati file di rete o PNG di gold.

## M0, contratto

`nursind.punch_coverage.v1`, policy `shadow.1.1`. Le policy precedenti restano immutate nei report gia' congelati. Identita' e record sono
immutabili in memoria e identificati da fingerprint deterministici. Ogni
report registra il digest dell'implementazione del pacchetto e della selezione.
Il riferimento di pagina e' il fingerprint di `[lot,ref]`. Le coordinate
`[x0,y0,x1,y1]` sono normalizzate nel layout orientato, origine in alto
a sinistra. Il report esplicita pagina, rotazione antioraria, dimensioni, DPI
effettivi e digest del raster. Le immagini non vengono salvate.

- `Evidence` conserva origine, tipo, ruolo ipotizzato, rettangolo, parola,
  intervallo di caratteri, confidence disponibile e attributi osservati.
  Le sottoporzioni dei token fusi usano una stima proporzionale. Non usarla
  direttamente come cella verificata. L'origine `layout` comprende testo
  nativo e parole senza confidence.
- `Obligation` distingue `document_layout`, `parsed` ed `effective`.
  Puo' riferirsi a evidenze, entita' pseudonime e dipendenze. Gli stati
  OPEN, CONFLICTING, MATCHED, EXCLUDED e INDETERMINATE sono locali alla
  diagnostica. Una proposta riporta la prossima azione suggerita.
- `Attempt` definisce input, strategia, parametri, obblighi, esito, costo,
  ripetibilita' e riferimenti ai risultati. La chiave di riuso esclude durata
  e lista di obblighi. M1 lascia sempre `attempts=[]`. Una prova di
  risoluzione distinta per obbligo sara' necessaria in M2.

## M1, interpretazione

1. L'inventario testuale rileva anche occorrenze fuse, orari espliciti
   compatti, suffissi e token deboli privi di forma temporale. Usa coordinate
   e intestazioni locali per separare timbrature, contabilita' probabile e
   ruolo dubbio. La classificazione resta euristica. Le continuazioni non
   ereditano automaticamente la data (vedere M1.1). Una parola malformata non crea un evento.
2. Il raster indipendente in scala di grigi usa al massimo 180 DPI e 12 milioni
   di pixel. Le componenti simili a caratteri sono confrontate con le aree
   coperte dalle parole, anche se non ci sono token o righe. Una copertura
   parziale resta visibile. Gruppi residui ricorrenti in fasce pertinenti
   sono segnali piu' forti. L'inchiostro da solo non prova che si tratti di
   una timbratura. Un raster bianco e' insufficiente per dedurre assenza.
   Solo una pagina priva di contenuti PDF, annotazioni, widget, parole ed
   eventi e interamente bianca puo' dare `documented_blank`. L'assenza
   puntuale in una cella e l'illeggibilita' definitiva restano da provare.
3. Il confronto con eventi attivi e utilizzabili applica una corrispondenza
   uno a uno per occorrenza fisica. Confronta ora, data o giorno e verso
   quando disponibili, revisione, indici e intersezione dell'ancora.
   Un evento privo di ancora compatibile resta dubbio. Un evento gia'
   associato non copre una seconda occorrenza. Gli eventi incompleti e quelli
   senza supporto sono riportati separatamente.
4. `observed_anchor_ratio` misura solo le occorrenze ancorate rispetto alla
   somma di ancorate, non rappresentate con ruolo pertinente e conflitti
   di ancoraggio/data. Con denominatore
   vuoto vale null. Consultare anche `uncertain`, `reasons` e `limits`.
   Il rapporto non misura la completezza del PDF. La copertura della pagina
   resta parziale. SUSPECT indica almeno un obbligo OPEN o CONFLICTING in
   una fase. INDETERMINATE non equivale a pagina corretta.

## Prova di regressione locale

```powershell
.venv/Scripts/python.exe -B src/scripts/validate_punch_coverage.py --sample runs/diagnostics/d11-rollout-20261226/b2-ready-audit-sample.json --reference runs/diagnostics/adaptive-coverage-20261226/regression-gold-v1.json --out runs/diagnostics/coverage-shadow-m1/repeat.json
.venv/Scripts/python.exe -B -m pytest -p no:cacheprovider tests/test_punch_coverage.py tests/test_structural_visual_gaps.py tests/test_recovery_plan.py -q
```

Il confronto facoltativo carica `--reference` dopo l'ultima rilevazione.
Richiede stessa revisione, chiave di pagina, digest, layout e lista
`baseline_missing` di triple data, ora e verso contenute in `expected`.
Usare questo confronto solo con la baseline congelata della stessa revisione.
`evaluation.pages[].missing` riporta ogni indizio di riferimento separato
dall'evidenza trovata. Un valore `reference_clock` con `evidence_id=null`
proviene esclusivamente dal riferimento. Non conta come rilevazione.
Le corrispondenze sono per pagina, con molteplicita', ora, verso e attributi
di data se osservati. Il riferimento non fornisce rettangoli per verificare
la precisione delle coordinate. Tenere la valutazione disattivata sui dati ciechi.

Alla revisione Workspace 966, `runs/diagnostics/coverage-shadow-m1/m1-v1.json`
ha completato 16/16 pagine in 9,7 s di elaborazione locale. Il campo `records`
coincide con il controllo senza riferimento `regression03.json`.

| Misura | Esito |
|---|---|
| READY con omissioni note segnalate | 4/4 |
| Pagine segnalate senza omissioni note | 6/12, una parzialmente illeggibile |
| Omissioni di riferimento | 21 |
| Lecco, occorrenze localizzate con ora e verso concordanti | 10, di cui 5 anche con giorno |
| Latina e Lecce | 18 e 12 gruppi residui in fascia, 11 omissioni non localizzate individualmente |
| Nuovi eventi o tentativi OCR | 0 |

La soglia di 21 omissioni localizzate non e' raggiunta. Le 16 pagine sono
una regressione conosciuta. Non estrapolare questi numeri ai blocchi.
Nessun evento e' stato recuperato o approvato da M1.

## Prima di M2

- Congelare rettangoli e righe verificati per gli 11 casi senza prova
  puntuale e controlli negativi omologhi. Misurare associazione uno a uno
  tra regioni proposte e riferimento, incluse omissioni senza parola.
- Verificare falsi allarmi su contabilita', letture parziali, data e verso
  discordanti, pagine senza indizi e famiglie mai usate nello sviluppo.
  Separare controlli leggibili e parziali. Misurare anche errori plausibili
  interamente coperti da parole ad alta confidence, oggi un limite.
- Validare il costo delle regioni, il limite di tentativi e i criteri di
  arresto prima di richiamare il recognizer. Conservare il testo originale,
  verificare trasformazioni, sorgente, prova individuale e replay delle fonti
  AI/manuali prima di qualsiasi pubblicazione. Non usare SUSPECT come
  selettore operativo automatico.

## M1.1, data fisica e pagine senza righe riconosciute

- La data non deriva dalle righe o dagli eventi del parser. Le parole con
  box validi vengono raggruppate per bande fisiche. Un giorno esplicito
  con giorno della settimana, o una data completa valida, e' evidenza
  locale; si esclude un token data/weekday con confidence nota <65.
- Una continuazione puo' ottenere solo il giorno della riga precedente
  quando e' interposta a due ancore consecutive con weekday coerente,
  passo di riga ricavato da altre coppie adiacenti, allineamento di almeno
  due timbrature e prova raster che la corsia data (giorno + weekday) e'
  vuota. Una corsia con inchiostro, un weekday senza numero, una riga
  disallineata o raster assente impediscono l'attribuzione. Non si
  inventano date complete quando sono noti solo giorni. Si conservano
  `day_basis`, `day_word_indices`, `day_bbox`, `next_day_indices` e
  `next_day_bbox`; il test di ancoraggio resta a uno a uno. La discordanza
  con un evento esistente produce `anchored_day_conflict`, non una
  correzione. `anchored_days` separa consistenti, sconosciuti e conflitti;
  `day_support_ratio` misura il supporto di giorno, non la correttezza
  globale della pagina. Un giorno coerente non prova il mese o l'anno.
- `structure` e' un record immutabile a livello pagina, composto prima
  del confronto con le entita'. Incluse bande di glifi, bande ricorrenti,
  ancore di giorno, orari direzionali, intestazioni, indizi stipendiali
  e bbox fuori cornice. Le obbligazioni di struttura possono riferirsi
  all'ID di questo record, invece di una singola parola o regione.
- `timecard_like` con zero righe a uno stadio produce
  `timecard_without_rows` (OPEN) e propone `check_row_structure`.
  `payroll_like` richiede la parola cedolino e almeno quattro tipi di
  etichette stipendiali senza timbrature direzionali e senza calendario
  ricorrente. E' solo un indizio, come `absence_hint`, `tabular_uncertain`
  o `indeterminate`; genera una verifica, mai una NON_ATTENDANCE
  automatica. `documented_blank` richiede prova del PDF sorgente e
  raster interamente bianco. L'esclusione puntuale vale soltanto se
  non ci sono token o eventi downstream, e non promuove una pagina.
- `sideways_text_ratio` misura i box verticali tra parole di almeno
  quattro caratteri, richiede almeno 20 parole. Non e' una decisione
  di rotazione. Serve a scegliere recuperi regionali o di pagina, senza
  fidarsi ciecamente della sola confidence OCR.

Il guardrail della corsia data risponde anche alle pagine rilevate nel
Blocco 1 dove il margine sinistro fisico e' tagliato: non si assegna una
numerazione se sono presenti solo weekday. E' necessario un recupero
indipendente, non la riscrittura automatica dei giorni.

I benchmark M1.1 si eseguono dalla radice con gli stessi parametri, su
`runs/diagnostics/adaptive-coverage-20261226/regression-gold-v1.json`,
`holdout-manifest-v1.json` e sui manifest dei campioni senza righe nella
cartella `runs/diagnostics/coverage-shadow-m1/`. L'ex holdout di 24 pagine
ha guidato l'affinamento: non e' piu' un test fuori campione. Una nuova
selezione di 45 pagine senza righe (45 gruppi, una pagina per gruppo,
20 cartellini, 20 amministrative e 5 incerte) usa il ledger visivo
indipendente solo a valle del rilevamento, senza riaddestramento.
# M1.1 benchmark congelato, revisione 966

| Campione | Risultato |
|---|---|
| Regressione 16 pagine | 4/4 false READY segnalate; 10/21 orari localizzati, 7 con giorno, 11 non localizzati; 6/12 controlli SUSPECT |
| Ex holdout 24 pagine, ora sviluppo | 2/2 pagine con errore di data segnalate; 4/4 conflitti giorno in Effective, zero conflitti giorno nei 22 controlli; 5/22 controlli SUSPECT invariati; 6 report parziali per bbox non validi |
| Campione mirato 18 pagine senza righe | 12/12 cartellini con timecard_without_rows, 0/6 controlli; 3 cedolini payroll_like, 3 riepiloghi ancora indeterminati |
| Campione disgiunto 45 gruppi | 18/20 cartellini timecard_like; 0/20 amministrative timecard_like, 1/5 incerti timecard_like; nessuna esclusione automatica |

I due cartellini non segnalati come `timecard_like` nel campione disgiunto
sono rimasti indeterminati con `absence_hint`, due intestazioni di
orario, zero timbrature direzionali e bbox verticali >98%. Sono una
priorita' di rotazione da confermare in M2, non una regola tarata dopo il
campione. Nessun errore di esecuzione sui campioni; report parziali ove
la geometria del layout e' imperfetta. Le misure sono riferite a campioni
selezionati, non stime di precisione o completezza dei blocchi. Le undici
omissioni individuali non ancora localizzate rimangono un criterio aperto
M1/M2. Nessun nuovo evento, nessuna nuova lettura OCR, nessuna modifica
operativa.

## M2, recupero adattivo shadow e budget

`nursind.punch_recovery.shadow.v1`, policy `m2.shadow.3`. Il piano
richiede il report M1.1 congelato, la stessa revisione Workspace e il
layout con fingerprint identico alla revisione dichiarata. Verifica gli
ID di pagina, struttura, evidenze, obbligazioni e i loro riferimenti.
Un piano modificato o un frame incoerente viene rifiutato. Nessun campo
Parsed o Effective viene modificato; il risultato non consente di
chiudere obbligazioni, pubblicare o inventare date/eventi.

```powershell
$env:PYTHONPATH='src'; .venv/Scripts/python.exe -B -m core.punch_coverage.recovery_cli --sample runs/diagnostics/adaptive-coverage-20261226/regression-gold-v1.json --baseline runs/diagnostics/coverage-shadow-m1/regression-m11-lane-final.json --out runs/diagnostics/coverage-shadow-m1/m2-new-plan.json
```

Aggiungere `--layout-replay` per eseguire le strategie di geometria
congelata senza OCR. `--cell-checkpoint` consente di riusare i risultati
storici esatti (checksum, identita' sorgente, pagina, versione reader,
fingerprint layout, token e bbox verificati). Il CLI non espone neanche un
flag per nuova OCR: l'API shadow `execute_plan` puo' usare il `CellReader`
locale solo con `allow_reread=True`, budget e verifica dei byte PDF e
raster M1. Il runner M3 dovra' coordinare quando attivarlo. Per i risultati
storici di rotazione:

```powershell
$env:PYTHONPATH='src'; .venv/Scripts/python.exe -B -m core.punch_coverage.recovery_cli --sample runs/diagnostics/adaptive-coverage-20261226/no-rows-audit/manifest.json --rotation-pilot runs/diagnostics/adaptive-coverage-20261226/no-rows-audit/rotation-ocr-pilot --out runs/diagnostics/coverage-shadow-m1/m2-rotation-replay-new.json
```

Strategie ordinate e motivazioni esplicite:

1. `REUSE_LAYOUT`: recupera le evidenze gia' esistenti in obbligazioni
   aperte o conflittuali, con stato/riferimenti/stesso frame. Una lettura
   senza giorno resta lessicale; non si genera un evento.
2. `REORIENT_LAYOUT`: solo se zero righe a uno stadio e forte quota di
   parole verticali (>=90%) piu' indizi indipendenti di timbratura/header.
   Trasforma il layout in entrambe le ipotesi 90/270, ricalcola structure
   ed evidenze, confronta ancore e clock. Non confonde verticalita' con
   verso di rotazione; l'ipotesi preferita resta da verificare visivamente.
   Nessuna ROI sul frame originale finche' la rotazione non e' verificata.
3. `REREAD_ROI`: solo regioni con obbligazione, ruolo pertinente, raster
   verificato e box cell-sized. Dopo il primo test sulla regressione si
   includono anche token incerti con confidenza nota <65 in punch_zone
   quando structure e' timecard_like. La policy di sviluppo scarta regioni
   microscopiche sotto 6,4 x 2,8 pt (soglie glifi M1 16x7 px a 180 DPI),
   celle oltre 200 x 36 pt / 3200 pt2 e box a ridosso del bordo. Priorita'
   a token malformati/dubbi localizzati, poi regioni, piccoli crop prima
   di quelli grandi a parita' di classe. I duplicati identici sono uniti.
   Le due letture raw 300 DPI e contrast 450 DPI del medesimo reader
   devono concordare su un E/U+orario esplicito, score >=0,85; la proposta
   non ha data o giorno inventati. Due riletture correlate non sono gold.

`HOLD_LIMITATION` richiede prova visiva esterna esplicita, limitazione
legata a identita' della pagina sorgente/layout (taglio fisico, giorno non
stampato, sorgente illeggibile), non l'assenza di un token OCR. Il CLI
accetta `--limitation-manifest` con `revision`, `records` costituiti da
`identity_id`, `source_digest`, `layout_revision`, `page_no`,
`reason`, `proof_digest` SHA256, `proof_file` relativo alla directory del
manifest; il file deve esistere sotto runs/diagnostics e avere SHA corretto.
Nessuna richiesta viene eseguita per i casi HOLD_LIMITATION. Il proof_file
permette di verificare a posteriori il giudizio visivo; non certifica
automaticamente il contenuto. Senza prova si mantiene HOLD_REVIEW o
proposta parziale; mai NON_ATTENDANCE implicita.

Budget per pagina: 8 attempt, 4 celle OCR massime (due invocazioni
recognizer per cella), 600.000 pixel di costo di ammissione conservativo
compresi pad e DPI, 60s controllati **tra** gli attempt, non timeout
interruttivo del recognizer. I costi non sono globali al job (M3).
La geometria effettiva del PDF deve stare sotto il limite ammesso.
I budget esauriti, attempt mancanti, fallimenti e proposte senza nuovo
supporto sono distinti; nessun tentativo pianificato e' esecuzione.
`Request` e `RecoveryAttempt` contengono digest immutabili, metodo, costo,
identita' sorgente/layout/bbox/verifica del reader, confronto before/after
con gli stessi digest degli eventi operativi, zero obbligazioni chiuse.
Il riuso per crop non dipende dagli ID delle obbligazioni, ma vincola
sorgente/pagina/layout/box/struttura strumento/versione. La cache raw e'
immutabile con checksum e pubblicazione esclusiva; un file corrotto non
viene sovrascritto o riutilizzato. Non omette o ritenta la lettura in
modo automatico. I confronti layout-only dipendono anche dal report M1.

### Replay e limiti di accettazione (rev. 966, nessuna nuova OCR)

| Prova | Risultato |
|---|---|
| Regressione 16 pagine, policy 1 (prima di sviluppo su gold bbox) | 10 reuse, 19 ROI, 0/11 gold box selezionati |
| Policy 2, dopo analisi gold (sviluppo) | 26 ROI, ancora nessuna localizzazione al cap |
| Policy 3, minimo geometrico | 10 reuse, 26 ROI, 78 micro-crop scartati, 7 troppo ampi, 81 oltre cap, 1 bordo; 0/11 gold box coperti >=50% e 0/11 IoU>=.5 |
| Replay reale 2 checkpoint B2 completati | 7 ROI identiche riusate, 5 proposte con due letture concordi, 2 irrisolte; 0 nuove celle/0 eventi |
| 3 pagine G050, replay OCR ruotato storico | 99/104 eventi visivi presenti nella lettura lessicale, parser 0 before/0 after, 99,46 s OCR storici (0 nuovi) |
| 18 pagine mirate senza righe | 6 HOLD_LIMITATION (0 tentativi), 6 HOLD_REVIEW, 6 piani; 6 reuse candidate, 3 remap ambigui e 12 ROI rinviate: nessuna nuova OCR |
| 45 pagine/gruppi disgiunti | 2 HOLD_LIMITATION, 24 HOLD_REVIEW, 19 piani, 13 remap proposti, 18 ROI proposte; nessuna lettura aggiuntiva |

I report locali `m2-regression-plan-v{1,2,3}.json`,
`m2-rotation-historical-v1.json`, `m2-historical-cell-pilot-v3.json`,
`m2-no-rows-{targeted,disjoint}-v3.json` sono sotto
`runs/diagnostics/coverage-shadow-m1/`. La verifica gold bbox e' a valle del
piano, non in input al planner; le policy 2 e 3 sono sviluppo dopo la
prima verifica e non costituiscono generalizzazione su quel gold.
I risultati supportano il riuso e il controllo del costo, non dimostrano
la localizzazione delle undici omissioni. Le bande larghe rimangono
indeterminate; aumentare il budget a caso non e' una soluzione. Il
recupero selettivo richiede localizzazione indipendente piu' precisa o
prova di leggibilita' in regione verificata, e resta HOLD in assenza di
prova. La pipeline operativa non deve attivare questo modulo prima del
replay e del controllo di compatibilita' M3/M4, inclusa la conservazione
delle fonti AI/manuali e dei precedenti eventi validi.

## M3, coordinatore iterativo per pagina (solo shadow)

`nursind.punch_coordinator.shadow.v1`, policy `m3.shadow.1`.
La pipeline operativa non richiama il coordinatore. Il CLI consente solo
la riproiezione diagnostica di layout/esiti gia' disponibili, **mai una
nuova OCR**. Un'eventuale chiamata al reader locale tramite API richiede
`allow_reread=True` e i relativi budget; i test usano un reader finto.

```powershell
$env:PYTHONPATH='src'; .venv/Scripts/python.exe -B -m core.punch_coverage.coordinator_cli --sample runs/diagnostics/coverage-shadow-m1/no-rows-m11-sample.json --baseline runs/diagnostics/coverage-shadow-m1/no-rows-m11-lane-final.json --limitation-manifest runs/diagnostics/adaptive-coverage-20261226/no-rows-audit/m2-limitations-targeted.json --workdir runs/diagnostics/coverage-shadow-m1/m3-demo --step-limit 2
```

Per proseguire usare gli stessi input/budget/workdir, sostituendo
`--step-limit 2` con `--resume` (o limitare ulteriormente il numero di
attempt della singola invocazione). `--out` opzionale scrive un nuovo
report JSON sotto diagnostics, non sostituisce un risultato precedente.
Si possono passare `--cell-checkpoint` piu' volte: ogni prova storica
viene verificata con digest e geometria M2, e legata alla manifest M3.

### Identita', journal e ripresa

- L'identita' esatta di un run lega PDF/pagina/layout/M1 record e policy,
  digest codice M2/M3 e reader, selezione, revisione, baseline, prove di
  limitazione, checkpoint storici, opzioni e budget. Il CLI confronta
  anche digest degli eventi Parsed/Effective, stato funzionale e conteggio
  righe contro lo snapshot Workspace in sola lettura. Pagine non leggibili
  o input divergenti non vengono scartati per avviare un run piu' piccolo.
- Il manifest e' immutabile in `<workdir>/runs/<run-id>/manifest.json`.
  Le decisioni vengono pubblicate atomicamente in `journal/*.json`, con
  sequenza e hash del predecessore. Un OS lease per workdir impedisce piu'
  writer concorrenti e si libera al crash del processo. La ripresa valida
  la catena, le transizioni, piani, ricevute M2 e rivalutazioni. Il normale
  iteratore applica solo i nuovi eventi al ledger in memoria; ricostruisce
  tutto dal disco una sola volta al resume. Non legge o scrive checkpoint
  della pipeline operativa.
- `ATTEMPT_RUNNING` e' persistito prima dell'esecuzione, inclusa la
  riserva di eventuale costo OCR. `ATTEMPT_RESULT` salva metodo, prima/dopo,
  esito, tempo, costo, receipt immutabile M2 e nuova rivalutazione. Una
  ricevuta gia' completata e valida salta completamente il tentativo nel
  resume. Se il processo e' caduto dopo il raw cache ma prima del receipt,
  finalizza dal cache senza ripetere OCR. Se e' caduto prima della prova
  di una ROI anche solo potenzialmente avviata, conserva la riserva e
  `HOLD_UNCERTAIN_INTERRUPTED`, mai una nuova lettura cieca. Solo remap e
  riuso geometrico senza OCR possono riprovare, una volta di default,
  entro il budget. Un fallimento storico poi recuperato resta nel journal
  senza classificare come fallita la pagina finale.
- Il cache raw condiviso e immutabile resta in `<workdir>/cache`; un nuovo
  run con budget diverso crea una nuova identita' ma puo' riusare i raw
  identici verificati. Cambi sorgente/layout/versione/reader non possono
  essere spacciati per resume. Una cache corrotta produce un HOLD, senza
  cancellarla o sovrascriverla. Il report terminale `final.json` e' unico;
  se manca dopo l'append terminale, viene ricostruito dal journal. Nessuna
  ulteriore esecuzione per un run terminale con stessi input.

### Rivalutazione e limiti

Dopo un tentativo si confronta il nuovo indizio con l'evidenza congelata:
`EXISTING_EVIDENCE`, `CORROBORATED_NO_PROGRESS` per stessa lettura di un
clock gia' osservato, `NEW_READING_UNVERIFIED` per variante diversa,
`ROTATION_HYPOTHESIS_UNVERIFIED` per ipotesi di frame. Solo una nuova
ipotesi univoca aumenta il contatore di **candidati non verificati**, non
chiude alcun gap o certifica una pagina. I riferimenti agli obblighi e il
relativo digest restano quelli iniziali. Non si aggiungono date o eventi
alla proiezione, neppure se due letture coincidono. Le rotazioni ambigue
non generano nuove ROI su geometria non ancora verificata.

Il coordinatore si arresta per: `HOLD_LIMITATION` (nessun tentativo),
`HOLD_REVIEW`, `HOLD_EVIDENCE` (prove/candidati non verificati),
`STOP_NO_PROGRESS` (default 3 tentativi non progressivi su ROI/remap;
zero disabilita soltanto questo stop), `STOP_BUDGET`, `HOLD_FAILED`,
`HOLD_UNCERTAIN_INTERRUPTED`. Tutte sono condizioni diagnostiche, non stati
consegna o recupero. Nessun `READY` viene generato. Budget M2 per pagina
piu' cap globale M3 (128 attempt, al massimo 8 round/pagina, 16 nuove celle
locali / 2.400.000 pixel ammessi nell'API, 120s di tentativi; nel CLI zero
live ROI). La riserva globale e' registrata prima del tentativo e non
viene dimenticata al crash; `live_roi_cells` misura soltanto le invocazioni
con receipt, `recovered_cached_live_cells_unknown` segnala quando una ROI
potenzialmente consumata e' stata ricostruita dal cache in resume. Tempo
misurato tra i tentativi (inclusa verifica sorgente del tentativo), non
hard timeout dell'inferenza, non include il tempo di fermo offline.
Non aumentare budget per far diventare positive riletture non probanti.

### Prove CLI, rev. 966, run M3 finali

| Campione | Diagnostica verificata |
|---|---|
| 18 pagine mirate senza righe | pausa dopo 2 tentativi, resume stesso run, 9 tentativi totali distinti (7 ulteriori receipt dopo resume); 6 HOLD_LIMITATION con 0 tentativi, 6 HOLD_REVIEW, 6 HOLD_EVIDENCE |
| 2 checkpoint storici OCR B2 | pausa dopo 3 tentativi, resume stesso run, 8 distinti totali (5 ulteriori receipt dopo resume), 6 ROI cache: 5 corroborazioni, 1 no_gain; 2 STOP_NO_PROGRESS |
| Tutti i replay | journal hash-chain verificato, nessun duplicato di request, 0 nuove OCR, 0 eventi, 0 obbligazioni chiuse |

Report `m3-targeted-{pause,complete}-vfinal.json`,
`m3-historical-{pause,complete}-vfinal.json`, `m3-final-verification.json`
alla cartella `runs/diagnostics/coverage-shadow-m1/`. Le prove storiche
precedenti restano congelate; il run finale M3 puo' riutilizzare i raw
immutabili del suo stesso workdir. 49 test mirati superati, inclusi
interruzione simulata prima/dopo il cache, fallimento e retry geometrico,
concorrenza, budget, pausa/resume, corruzione journal/cache, mutazione
sorgente, prova storica cambiata/impedita, nuova generazione a budget
differente e final artifact rigenerato. La prova reale non coinvolge
un'interruzione fisica del PC durante OCR (questo scenario e' testato
in simulazione); nessuna OCR live e' stata lanciata dal coordinatore.
Il criterio M2 di localizzazione puntuale delle undici omissioni resta
aperto (0/11 al budget). M3 verifica orchestrazione e preservazione delle
prove; non autorizza M4 a pubblicare o considerare risolti i gap. Il test
produttivo con fonti AI/manuali rimane nel futuro M4/M5.
La terza invocazione CLI `--resume` del run storico gia' terminale ha
restituito il JSON identico byte per byte (`A4C58861...`) e 22 eventi di
journal invariati, senza ulteriori attempt. Questo e' un test di
idempotenza reale del percorso CLI (oltre ai test sintetici di crash).

## M4 — bridge Explorer/Workspace a sola lettura (staging, non attivo)

Il contratto `nursind.punch_coverage.explorer_shadow.v1` (`m4.shadow.1`)
sta in `core.punch_coverage.integration`, separato dai fingerprint del
motore M1/M2/M3 e da Parsed/Composition/Projection. Un bundle immutabile
con massimo 64 pagine lega l'identità `(lot,ref)` alla SHA256 del PDF, alla
revisione/layout effettivi, al parser_run **della pagina** (run ID,
versione, fingerprint), alla revisione Workspace e ai digest di Parsed
(incluse entità e gap), Effective, fonti AI/manuali anche inattive e READY.
La selezione e gli eventi/righe/stato funzionale coincidono con il report
M1 congelato. Un risultato M3 è opzionale ma deve essere terminale, con
manifest, baseline, selezione, journal hash-chain e ricevuta terminale
coerenti; nessuna chiusura o evento ammessi. La build non ricalcola OCR,
non modifica il PDF, e non può scrivere nel database. I bundle vengono
salvati esclusivamente in `runs/diagnostics/punch-coverage-explorer/<id>.json`.
La generazione è content-addressed e non viene sovrascritta; un diverso
codice bridge o una revisione globale nuova invalida la visualizzazione.
La scelta di una generazione è esplicita, non cerca l'ultima per data.
Gli snapshot storici identificano il proprio codice M1/M3, non sono
presentati come una nuova analisi della pagina.

CLI (PowerShell, un comando per riga):

```powershell
$env:PYTHONPATH='src'; .venv\Scripts\python.exe -m core.punch_coverage.integration.cli seal --sample <manifest.json> --baseline <m1-report.json> --coordinator-run <m3-workdir/runs/run-id>
$env:PYTHONPATH='src'; .venv\Scripts\python.exe -m core.punch_coverage.integration.cli get --enabled --generation <id> --revision <workspace-revision> --lot '<lot>' --ref '<page-ref>'
```

Il modulo staged `api.punch_coverage_shadow.configured_router(runs,
demo=security.demo)` espone un solo GET:
`/api/workspace/punch-coverage-shadow?lot=…&ref=…&revision=…`. Va montato
in `api.server.create_app` **solo dopo approvazione**, sotto l'autenticazione,
CORS e TrustedHost già presenti (mai come server separato pubblico). Non è
stato montato nel backend operativo per evitare reload mentre i recuperi sono
in corso. Default off anche se esiste un bundle, sempre off in demo. Per il
pilot futuro configurare `NURSIND_PUNCH_COVERAGE_SHADOW=1` e
`NURSIND_PUNCH_COVERAGE_GENERATION=<id>`, senza parametri di filesystem
provenienti dal browser. Nessun restart è stato effettuato.

Risposte HTTP no-store: `DISABLED`, `UNAVAILABLE`, `STALE`, `NOT_ANALYZED`,
`AVAILABLE`. Solo quest'ultima restituisce `coverage_state: SUSPECT |
INDETERMINATE` e `scope: partial`, stato operativo originale separato,
limiti, struttura osservata, evidenze, obblighi diagnostici con bbox nel
frame OCR attestato, `entity_witnesses` (ID diagnostico → ID entità originale
per stage), `recovery` con HOLD/STOP e riferimenti ai candidati non verificati.
Mai interpretare un'assenza di evidenza come pagina completa. Se c'è mismatch
non si restituiscono vecchi bbox/obblighi né si sostituisce READY. Tutte le
risposte hanno `diagnostic_only=true`, `canonical_changed=false`,
`events_admitted=0`, `gaps_closed=0`. Il frontend potrà disegnare un pannello
separato “Copertura sperimentale” solo con stato AVAILABLE, mantenendo i
controlli di revisione canonici immutati. Non visualizzare un punteggio
come probabilità di completezza; M2 resta 0/11 al budget sui gold box.

Verifica: il test HTTP con fixture SQLite reale controlla flag off/on,
405 per mutazioni, preservazione byte-per-byte del DB/PDF/bundle e degli ID
AI/manuali/parser/READY/gap; revision, parser, layout, PDF, fonti attive,
READY, Effective e bundle alterati non restituiscono evidenze. Artifacts M1 e
M3 devono appartenere alla stessa revisione; un M3 PAUSED non può essere
sigillato come terminale. Nessuna proiezione produttiva, UI o pubblicazione
è stata modificata. La verifica su Explorer operativo e l'attivazione del
route e del relativo pannello rimangono a valle del gate e di M2.

Replay effettivo rev966: sigillate 20 pagine in due generazioni, 18 no-row
(`6ef3cbf7…efdf2b`: 6 HOLD_LIMITATION, 6 HOLD_REVIEW, 6 HOLD_EVIDENCE)
e 2 storiche B2 (`af3bddb5…4f05a2`: 2 STOP_NO_PROGRESS). L'API staged
in-process ha verificato HTTP 200/AVAILABLE per un caso di ciascuno dei
quattro stati, revisione 965 STALE per entrambi i bundle, 0 cambiamenti
canonici. Le sei HOLD_LIMITATION hanno zero tentativi. Report locale
`runs/diagnostics/coverage-shadow-m1/m4-final-verification.json`.
55 test mirati M1/M2/M3/M4 superati, Ruff e diff check OK; nessun avvio OCR.

M5 e protocollo di rollout: [punch_coverage_m5_rollout.md](punch_coverage_m5_rollout.md).
