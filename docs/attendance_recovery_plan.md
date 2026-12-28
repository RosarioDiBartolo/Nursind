# Recupero e aspettative di presenza

## Contratto e stato

Implementazione incrementale A → B → C → D. Nuove regole esclusivamente in
anteprima esplicita, senza pubblicazione, OCR, chiamate AI o modifica delle
consegne. Il pairing operativo resta a 16 ore; la diagnostica usa 12 ore.
Le prove di sviluppo del 28 dicembre sono in
`runs/diagnostics/page-coverage-expectations-20261228/` e non sono gold indipendente.

| Incremento | Stato | Accettazione |
|---|---|---|
| A: recupero celle data, parole fuse e righe con bordo | Implementato in anteprima | Copia immutabile degli input; parser/composizione canonici; prove negative; delta fino a Effective |
| B: calendario mensile fra pagine | Inventario diagnostico implementato | Identità registrata; distinzione calendario/elenco movimenti/formato indeterminato; confini e conflitti |
| C: aspettative E/U | Diagnostica implementata | Ogni evento valutabile contabilizzato, durata positiva ≤720 minuti, ambiguità e duplicati preservati |
| Explorer: anteprima e riconciliazione | API, pannello e ingresso nella revisione protetta implementati, non distribuiti | Dati vincolati a revisione e fonti; conteggi Medium grezzo/recuperato e lacune distinte |
| D: validazione disgiunta e attivazione | Non attivato | Gold indipendente, anteprima approvata, nessuna perdita/revisione indebita |

## Interfacce

- Recupero: layout congelato + raster verificato → copia del layout + prove delle modifiche.
- Ricomposizione: usare parser e composizione Workspace esistenti, con le fonti AI/manuali originali.
- Aspettative: pagine Effective → calendario e coppie diagnostiche, senza modificare eventi o READY.
- Explorer: mostrare separatamente delta degli eventi, lacune e aspettative; una proposta non chiude un gap.
- Riconciliazione: riusare OPEN/RESOLVED/COVERED/CONFLICTING e riferimenti alle entità; mai chiudere per conteggio.

## Verifica e limiti operativi

Test mirati e al massimo due worker; nessun replay globale. I test usano
directory temporanee e fixture sintetiche. Confrontare prima/dopo data, ora,
verso, identità e fonti, non soltanto il numero di eventi. Campioni già studiati
sono regressioni; non usare il confirmatory riservato per sviluppo.
Ogni workflow deve offrire INFO heartbeat, riepilogo breve e JSON esplicito.
L'attivazione LIVE e la rigenerazione delle consegne restano escluse.

## Ingresso Medium e discovery senza testo nativo

`preview_attendance.py` consuma le ricevute già archiviate, senza importare o
modificare gli script attivi del job Kaggle/Colab. Verifica checksum della
ricevuta, riga del manifest, produttore, SHA PDF, pagina fisica, vecchio layout,
frame e ledger di esclusione. Pagine escluse o con revisioni attive non entrano
nel recupero Medium. L'originale e il nuovo OCR restano immutati; il controllo
delle celle viene ricalcolato sul PDF verificato. Il comando usa un solo worker.

Passaggio incrementale limitato, ripetibile dopo nuovi arrivi:

```powershell
.venv\Scripts\python.exe src/scripts/preview_attendance.py --workspace runs/.workspace.sqlite --medium-archive runs/diagnostics/ocr-v6-medium-20261228 --discover-medium --limit 3
```

I report mantengono baseline, fonte Medium, candidato Parsed, simulazione
Effective, delta prima/dopo recupero, lacune e aspettative. Storico per firma
e puntatore dell'ultima anteprima sono sotto `runs/diagnostics/attendance-preview/`.
Il journal riprende i documenti non ancora completati; errori deterministici
non affamano gli altri documenti. La revisione Workspace e la policy fanno
parte dell'identità. Ogni anteprima è limitata a 250 pagine di contesto;
documenti più grandi rimangono esplicitamente HOLD, senza fallback globale.

Dopo l'anteprima Medium, il discovery include anche le pagine senza nuove
letture. Selezione per lotto/SHA PDF/pagina fisica e `native_chars=0` nel
censimento esistente; pagine native mai incluse. Identità della persona e lotto
consentono di riunire documenti e mesi. Senza identità registrata si mantiene
l'incertezza. Il contesto nativo escluso può lasciare coppie di confine aperte.
Le anteprime Medium fresche sono incluse esplicitamente come proposte non
pubblicate; la baseline continua a essere Effective corrente.

```powershell
.venv\Scripts\python.exe src/scripts/preview_attendance.py --workspace runs/.workspace.sqlite --discover-scans --census benchmarks/ocr-study-20261228/census.csv --limit 100
```

Il journal separato è `runs/diagnostics/attendance-discovery/<revision>/<policy>/`.
Ripetere il comando riprende i gruppi pendenti. `--json` emette il risultato
completo; default e verbose mantengono stdout breve. Exit code 0 = passaggio
completo, 2 = parziale/pending/HOLD, 1 = errore. INFO e heartbeat su stderr.
Explorer legge entrambi i risultati tramite l'endpoint diagnostico esistente;
nessuna richiesta GET avvia elaborazioni o modifica gli stati canonici.

## Accettazione ancora necessaria

- La ricomposizione mensile rileva conflitti; non corregge ancora un mese
  stampato nei totali su righe separate né isola automaticamente una riga
  incoerente dal controllo del titolo.
- La UI mostra le proposte; l'associazione manuale evento-lacuna per tutte le
  nuove categorie e la navigazione fra le due pagine di una coppia restano da
  completare. Le azioni esistenti in Integrate/Effective restano disponibili.
- Nessuna confidence di completezza deriva da calendario o pairing.
- La pubblicazione selettiva riusa `derived_page_admission` per target senza
  eventi e `derived_geometry_rebind` per la coorte con mapping visivo univoco,
  senza fonti e senza nuove lacune geometriche. Le altre coorti restano HOLD;
  non allentare i controlli per farle passare. Il ricalcolo canonico resta
  responsabilità della pubblicazione protetta; il discovery mostra lo stato
  registrato senza trasformare aspettative in attestazioni di copertura.
- Prima dell'attivazione servono verifica visiva disgiunta, simulazione di
  pubblicazione e rollback e assenza di writer concorrenti sul lotto scelto.

## Percorso Explorer e prove dell'incremento

Dal pannello Diagnostica, **Prepara verifica della proposta** importa una sola
pagina dell'anteprima fresca nel workflow `page_reprocess_review` già esistente.
Il POST `/api/workspace/page-reprocess` con `attendance_preview: true` non avvia
OCR: verifica revisione, baseline, PDF, fonti e storico, conserva tutti i sibling
e scrive soltanto lo stato privato del job. Ripetere la richiesta riusa il job.
La schermata esistente verifica sul PDF ogni aggiunta, ricollegamento e cambio
di lacuna. Nessuna approvazione viene generata dall'importatore. La successiva
azione esplicita usa backup, admission e rollback esistenti.

Verificati su fixture isolate: parser/composizione reali; limiti 12h e 24:00;
ambiguità; recuperi positivi e negativi; checksum Medium e revisione inattiva;
ripresa e cache; CLI normale/verbose/JSON, esito parziale e heartbeat durante
attesa; API diagnostica e ingresso nella revisione visiva. Il frontend ha test
di rendering separato per discovery, conteggi Medium e preparazione esplicita.

Il primo passaggio completo del discovery, revisione 3541, ha selezionato
11.801 pagine non native in 232 gruppi: 100 elaborati, 132 pendenti, zero errori.
Questi numeri descrivono il perimetro e l'esecuzione, non recuperi accettati.
Le anteprime reali iniziali hanno usato campioni limitati; nessuna integrazione
LIVE né consegna pubblicata è stata modificata. Validazione visiva disgiunta e
verifica nel browser distribuito ancora pendenti.

## Precisazioni sul perimetro e sulle consegne

Il censimento fisico contiene 11.801 riferimenti senza caratteri nativi, tutti
associati al Workspace (zero riferimenti non mappati). La seconda passata ha
rilevato un conflitto fra `has_text_layer` storico e il censimento: nel primo
gruppo interessato, 38 pagine avevano effettivamente zero caratteri nel PDF.
Il discovery ora verifica la fonte nei casi discordanti; una fonte assente
resta HOLD e un PDF con testo effettivo viene escluso. I journal delle policy
precedenti rimangono storici e non valgono come completamento della nuova.

La selezione puntuale delle anteprime distingue inoltre: testo nativo
utilizzabile invariato; fonte verificata senza testo eleggibile; CID illeggibile
eleggibile soltanto con `method=ocr` e `ocr_reason=unmapped_pdf_glyphs` nella
provenienza estrattiva; origine sconosciuta o mista HOLD. Il censimento CSV
attuale non contiene l'instradamento estrattivo CID: non allarga automaticamente
la selezione ai suoi 60.789 record classificati nativi. Per enumerare la coorte
CID occorre collegare quella provenienza senza assumere che ogni pagina OCR sia
priva di testo nativo utilizzabile. Nessun nuovo OCR è richiesto.

Il pairing 12h è soltanto un localizzatore: include un caso realmente spaiato,
non crea controparti, non è un vincolo di ammissione né una ragione autonoma di
blocco. Le pagine AI/manual-reviewed rimangono diagnostiche.

Le consegne riusano `delivery.group_identity`, `receipt_current` e il comando
`workspace delivery generate`, già basati sull'identità del gruppo e non sulla
revisione globale. Il test esistente verifica ora anche che una revisione
estranea lasci invariati fingerprint e consegna (`employees_recomputed=0`).
Dopo una pubblicazione verificata, usare lo status/dry-run esistente e
selezionare i soli gruppi divenuti obsoleti; non forzare tutti i 23 gruppi.
Non sono stati modificati né eseguiti i writer delle consegne attive.

## Regressione reale e pubblicazione del codice

Sulle cinque pagine di regressione già studiate (9, 19, 20, 99, 196), il
percorso integrato ha confermato 108 eventi precedenti, 53 Medium grezzi e 109
dopo recupero: una aggiunta candidata, zero eventi precedenti rimossi.
Le 191 pagine di contesto sono conservate. È una regressione, non gold visivo
disgiunto né autorizzazione a pubblicare. Report locale completo:
`runs/diagnostics/attendance-preview/3541/6fe632817ee2d2c414ec5b5a0e966149aa713df9dbea1ebf0f50869b9cbcc5e0.json`.

Il candidato completo pesa circa 115 MB. Explorer usa un indice di circa 190 KB
legato al checksum del report, conservando il candidato per la revisione;
gli indici non richiedono un replay. Il CLI li genera dopo le anteprime e può
ricostruirli dai report esistenti:

```powershell
.venv\Scripts\python.exe src/scripts/preview_attendance.py --workspace runs/.workspace.sqlite --index-existing --limit 10
```

Il discovery della policy finale resta **parziale**: 1 gruppo su 232, 231
pendenti alla revisione 3541; i 100 gruppi della policy precedente non sono
conteggiati come validazione corrente. Il comando `--discover-scans --limit 100`
riusa i gruppi freschi e prosegue i pendenti, un worker. Lo stato COMPLETE
richiede pending/failed/held_pages tutti a zero. Non confondere la copertura
del censimento (11.801/11.801 riferimenti associati) con l'analisi completata.

Codice pubblicato sul ramo remoto `codex/attendance-recovery-preview` in
entrambi i repository. Primo incremento backend `70d23da`, Explorer `31ee2f3`.
Verifiche: 67 test d'integrazione/protezione e 30 test mirati successivi (molti
sovrapposti), 8 test sull'indice/API/revisione, 104 test frontend e build. XML locali in
`runs/diagnostics/attendance-validation-20261228/`. La build segnala anche una
parentesi JSX preesistente in `explorer-detail.jsx:229`, oltre agli avvisi di
dimensione bundle; non è stata modificata in questo intervento.

## Stato iniziale del checkout

Base osservata `25c8e0b`, branch `codex/animated-grid-inspector`. Modifiche
concorrenti preesistenti: filtri di raccolta, test e documentazione Explorer.
Non includerle nei commit di questo piano. Il branch contiene commit locali
preesistenti: verificare la destinazione prima del push.

## Continuazione operativa: discovery e collegamenti, 28 dicembre ore 18

Il batch riprendibile è stato avviato con un solo worker, PID **26196**,
revisione Workspace 3541 e policy `9e9e50c640ade54f74d356effba18be2d8f920eb2907c21f4d66a8c21a7098ce`.
Il primo tentativo PID 6844 era terminato senza elaborare: non va considerato
attivo. Log, stdout e PID sono registrati in
`runs/diagnostics/attendance-discovery/batch-20261228/job.json`.
Il processo corrente ha caricato il CLI del commit `203c05d`; gli incrementi
successivi non modificano i suoi moduli di valutazione né la policy del journal.

Comando verificato, dalla radice del repository, per riprendere **dopo l'uscita
del processo corrente**, senza un secondo batch concorrente:

```powershell
.venv\Scripts\python.exe src/scripts/preview_attendance.py --workspace runs/.workspace.sqlite --discover-scans --census benchmarks/ocr-study-20261228/census.csv --limit 100 --until-complete
```

Il CLI aggiornato conclude anche l'audit di origine e salva `batch-summary.json`
accanto a `journal.sqlite`. Il processo già avviato scrive invece `summary.json`:
il suo esito va letto insieme a `source-scope-summary.json`, già prodotto.
Successo del censimento significa pending=0 e failed=0; non significa ammissione
dei recuperi né completezza delle timbrature. L'esito complessivo resta PARTIAL
finché esistono HOLD. Il checkpoint consente di riprendere senza rielaborare
i gruppi freschi; nessun processo OCR è avviato dal comando.

Audit effettivamente eseguito: **11.696 scan**, **105 no_text_no_image**, **zero
non associati**, **60.789 native escluse**. Tutte le 105 no_text_no_image restano
HOLD (`no_text_no_image_requires_blank_proof`). Origini non classificate sono
HOLD; l'API non presenta come conclusa una pagina senza audit di origine.
L'estensione CID rimane separata e richiede provenienza OCR verificata.

Explorer ora collega gli ID delle coppie, gli spaiati e le alternative a pagine
esistenti dello stesso lotto. L'indice v2 conserva anche gli ID dei nuovi eventi
candidati; il report reale esistente è stato reindicizzato senza replay.
Le coppie diagnostiche rimangono a 12h, il pairing operativo a 16h.

Il nuovo `attendance_period_evidence` è collegato alla diagnostica della pagina
scan in Explorer: riconosce mese e anno esatti su due/tre righe fisicamente
adiacenti con etichetta di periodo, ancore disponibili e assenza di lacune OCR
sui token. Richiede almeno tre giorni distinti coerenti e isola le altre righe
in HOLD. Distingue date derivate da giorno+periodo dalle date intere stampate.
Non materializza eventi, non sostituisce periodi e non attribuisce approvazioni.
La materializzazione selettiva dei recuperi di periodo resta da validare su
fonti disgiunte prima di collegarla all'ammissione esistente.

Restano espliciti: fine del batch in corso; verifica visiva disgiunta dei nuovi
recuperi; riconciliazione generale evento-lacuna per categorie; nuove ricevute
Medium da ammettere selettivamente; verifica browser/deploy. Nessun aggiornamento
LIVE o rigenerazione delle consegne pubblicate. L'audit aggiuntivo sulle perdite
del parser fra i due OCR è stato sospeso su indicazione delle 17:59: conservarne
le evidenze già prodotte, senza nuovo audit o refactoring dell'adattatore.

Verifiche di questo incremento: 16 test backend sulla prima combinazione;
12 test mirati dopo il vincolo finale sull'audit (sovrapposti, non sommare),
Ruff e diff-check riusciti; 111 test frontend e build riusciti. Verificato anche
l'ingresso `api.coverage_diagnostics.get` su una pagina scan reale di revisione
3541: origine eleggibile, esito di discovery COMPLETE per quel gruppo e periodo
HOLD, sempre PROPOSAL_ONLY. Questo non è una validazione visiva del documento.
Reindicizzazione reale: un indice v2 creato, quattro report di vecchia policy
saltati, zero errori e zero replay.

## Esito del discovery e validazione selettiva (ore 18:10–18:30)

Discovery concluso: 232/232 gruppi, 11.801 pagine, pending=0, failed=0.
L'aggregato separato `aggregate-v1/summary.json` conserva gli HOLD di origine:
6.444 pagine nel primo blocco (4.873 protette, 80 HOLD di origine), 5.357 nel
secondo (4.755 protette, 25 HOLD di origine). Totale protette 9.628.
Tutte le proiezioni canoniche sono valide, ma nessuna ha il flag operativo
attivo: gli scope memorizzati sono reviewed/unknown/detached_unknown/
scoped_nonintersection/archive_unknown, mai verified_clear. Il report legge
gli stati memorizzati, non li ricalcola per rendere ammissibili i candidati.

La materializzazione selettiva è ora disponibile **soltanto in artifact separati**:

```powershell
.venv\Scripts\python.exe src/scripts/preview_attendance_period.py --workspace runs/.workspace.sqlite --lot '<lot esatto>' --ref '<ref esatto>'
```

Richiede una pagina scan già censita, PDF verificato e frame supportato; riusa
target, dipendenze, riconciliazione e merge documentario esistenti. Rifiuta
perdite, duplicati nuovi o modifiche delle entità precedenti. Conserva lo stato
canonico e scrive l'esito di ammissione come HOLD o verifica ancora necessaria.
Il test positivo recupera tre eventi e le rispettive lacune periodo/data/evento,
lasciando aperta una riga incoerente. Questo test non è un recupero reale accettato.
Explorer legge il riepilogo del candidato solo se revisione, baseline e producer
corrispondono; il pannello non espone un'azione di attivazione per questo artifact.

Tre fonti distinte sono state controllate sul render PDF originale, dopo
esclusione delle fonti riservate. Artefatti locali:
`aggregate-v1/period-validation.json`, `visual-validation-notes.json` e
`explorer-preview.html`. Esiti reali: zero aggiunte, tutte HOLD.

- Fonte `0f40bf7bef00`, pagina 30: titolo/colonna giorni tagliati e deskew
  registrato non supportato; nessuna data dedotta dalla posizione della riga.
- Fonte `02689004a7e1`, pagina 20: settembre 2021 leggibile nel footer su due
  righe, contro marzo 2021 nel contesto Effective; sei timbrature visibili,
  zero READY e nessuna riga collegata nel contesto. La diagnostica ora riconosce
  il periodo stampato separando una riga di totali interposta. Restano da
  collegare righe/target e verificare la correzione del periodo. Questa pagina
  ha informato il fix e non viene presentata come gold confermativo indipendente.
- Fonte `0b620a7a6d83`, pagina 30: venti timbrature visibili nelle colonne E/U,
  sette READY correnti; i campi orari delle causali sono separati. Restano prove
  di associazione alle colonne e di una lettura oraria, senza refactoring parser.

Snapshot HTML prodotto dal componente Explorer reale, senza API di scrittura.
Il browser controllato ha rifiutato il protocollo locale `file:`: la verifica
visiva di quello snapshot nel browser resta pendente. Nessun aggiramento del
blocco né avvio del backend completo, il cui startup avvia geometry_refresh.
Test del componente e build sono verificati; non è un deploy del sito remoto.

Prima passata incrementale Medium corrente: 127 gruppi individuati, tre
documenti elaborati (sei pagine), un HOLD e 123 pendenti. Sono anteprime, non
letture ammesse. La coda e gli indici esistenti restano il punto di ripresa;
nessun OCR aggiuntivo, nessuna revisione pagata e nessun dato operativo cambiato.

Seconda passata Medium: dieci documenti elaborati e tre riusati, 19 pagine;
due aggiunte e una rimozione proposte (non recuperi accettati), tre HOLD
(due pagine protette/escluse, un documento oltre il limite di 250 pagine).
Le nuove ricevute hanno ampliato la coda: 128 gruppi ancora pendenti al termine
di questa passata. Riepilogo `runs/diagnostics/attendance-preview/medium-next-summary.json`.
Il successivo discovery selettivo ha aggiornato 11 gruppi e riusato 221:
zero pendenti/errori di elaborazione, 105 HOLD di origine. Aggregato finale
rigenerato dopo questo checkpoint in 7,3 secondi, senza letture full-detail.

Audit fisico delle 105: 75 raster con pixel visibili, 30 interamente bianchi;
25 dei 30 hanno tracciati vettoriali, solo 5 non hanno gli oggetti PDF controllati.
Zero errori; nessun OCR. Il vecchio censimento raster aveva 105 corrispondenze
SHA/pagina, ma nessun frame verificato: conservato come storico, non utilizzato
per attestare il bianco. Le nuove ricevute conservano SHA/frame PDF e metriche,
sempre HOLD. API verificata su un caso con pixel visibili e uno bianco con
vettori: entrambi PARTIAL e stato operativo invariato. Si veda
`blank-audit-v1/summary.json` e `api-validation.json`.

Dodici ulteriori fonti disgiunte controllate sui layout congelati: undici senza
periodo riconoscibile secondo il contratto, una con periodo stampato ma nessuna
riga collegata. Tutte HOLD, nessuna materializzazione reale autorizzata dalle
prove attuali. Questo esito non misura la prevalenza nell'intero censimento.

Verifiche finali: 20 test backend integrati (inclusa regressione calendario),
6 test aggregato, 3 audit fisico, 2 helper raster; 113 test frontend e build.
Il materializer mantiene il pairing operativo invariato e normalizza anche
24:00 nel controllo dei duplicati. Nessun job di monitoraggio viene lasciato
attivo da questa fase; i comandi restano puntuali e riprendibili.

Ripresa integrata, dalla radice del repository: il census fornito alla passata
Medium attiva in sequenza il refresh dei gruppi mensili/E/U interessati e
l'audit del perimetro, riusando il journal. La coda conserva il percorso del
riepilogo delle aspettative e mantiene PARTIAL quando rimangono HOLD.

```powershell
.venv\Scripts\python.exe src/scripts/preview_attendance.py --workspace runs/.workspace.sqlite --discover-medium --medium-archive runs/diagnostics/ocr-v6-medium-20261228 --census benchmarks/ocr-study-20261228/census.csv --limit 10
```

Una passata è limitata a dieci documenti, un worker; i nuovi arrivi restano
pendenti per la passata successiva. Otto test del CLI verificano ripresa,
cambio revisione, modalità normale/verbose/JSON e propagazione dello stato
parziale fra Medium, indice e aspettative. Non è un comando di ammissione.


### Incremento diagnostico detached — 28 dicembre, revisione 3541

Il percorso opt-in `--detached-audit` verifica il sigillo del ledger locale,
poi ricalcola con `review_history_inventory.historical_binding` TUTTE le prove
storiche detached di La Spezia: ID/payload, generazione, receipt, documento,
SHA e pagina, infine l'identità corrente. Una prova mancante, extra, modificata
o HOLD interrompe l'intero lotto. Nessun cambiamento a `source_history` o
all'eleggibilità operativa. Gli altri lotti restano fuori dal percorso.

La selezione verificata comprende 397 pagine in 46 documenti, incluse 31 pagine
libere nei due documenti misti (15+16). Altre 29 ricevute La Spezia sono escluse
dal ledger Medium. Fonti attive, revisioni anche inattive, archivio REVIEWED e
alias fisici delle revisioni detached restano protetti. Le 104 candidate degli
altri lotti non vengono elaborate da questo comando. Le 45/45 prove La Spezia
sono ricontrollate anche dentro ogni preview: la non intersezione diagnostica
non concede clearance operativa.

Il dry-run reale dal CLI sul documento chiave
`7018676b5af38f5fbb3bd9cc323c446586a342fce8b28362623b23f60da922b8`
ha elaborato 15/15 pagine con frame verificato e conservato le altre 12.
Il confronto con Effective rileva 448 → 422 eventi READY nell'intero documento:
14 occorrenze aggiunte, 40 rimosse. **HOLD per ammissione**: non è un candidato
add-only. Nessuna perdita nei dati esistenti: sigilli Effective e fonti invariati,
zero cambiamenti delle pagine di contesto, revisione ancora 3541.
La verifica locale è `runs/diagnostics/attendance-preview/detached-dry-run-check.json`.
Non è stata riaperta l'indagine sulle perdite parser; non sono stati eseguiti
OCR, review, promozioni o pubblicazioni. COMPLETE nel report significa analisi
terminata, mai autorizzazione alla sostituzione.

Handoff dalla radice del repository, un worker, massimo dieci documenti per
passata (il batch NON è stato avviato):

```powershell
.venv\Scripts\python.exe src/scripts/preview_attendance.py --workspace runs/.workspace.sqlite --discover-medium --medium-archive runs/diagnostics/ocr-v6-medium-20261228 --detached-audit runs/diagnostics/attendance-preview/detached-binding-audit-20261228.json --limit 10
```

Aggiungere `--plan-only` per la selezione senza replay, oppure `--document-key`
con una chiave del piano per un campione esatto. Ripetere la passata se pending>0;
exit 2 indica PARTIAL, exit 1 errore, exit 0 COMPLETE. I dettagli sono negli
artefatti; `--json` abilita stdout strutturato. Il checkpoint è
`runs/diagnostics/attendance-preview/detached/<identity>/queue.json`, dove identity
lega archivio, policy, revisione, sigillo detached e filtro documenti. Il piano
è nello stesso spazio come `plan.json`. Il vecchio queue.json resta intatto;
le preview precedenti restano archiviate per signature, senza attribuzione alla
nuova policy. Cambiare codice, ledger, revisione o filtro crea una nuova identità.
Criterio di completamento batch: pending=0; gli HOLD vanno letti separatamente,
nessuna promessa di ammissione. Non usare `--census` in questo incremento isolato.

Validazione: 37 test distinti fra storia immutabile, guardia detached, coda,
CLI, preview e Medium. Inclusi prove mancanti/manomesse, altri lotti, alias,
revisioni inattive, documenti misti, ripresa/checkpoint, normale/verbose/JSON,
fallimento parziale e heartbeat durante attesa. Il primo avvio pytest falliva
nel setup temporaneo della sandbox; ripetuto con basetemp locale, tutti passati.

### Compatibilità con protected scoped v2, senza pubblicazione

`promote_scoped_parser.py --dry-run-bundle` accetta il contratto
`nursind.scoped_parser_patch.v2`; non accetta direttamente questa preview né
il ledger detached come prova di nuovi eventi. Servono un bundle indipendente
con revisione/generazione correnti, patch page riconosciuta e ancestry valida,
parser/config installati, SHA sorgente/layout, input fingerprint e overlay,
candidati esatti, partizioni parse/reuse/hold complete, sigilli prima/dopo di
projection/righe/gap Parsed ed Effective per tutte le pagine, digesti delle
fonti (anche ordine/rowid) e baseline READY. La selezione corrente deve inoltre
mantenere le pagine revisionate in reuse/hold e ottenere clearance separata
prima di qualsiasi futura operazione; la sola non intersezione non basta.

Per un'aggiunta verificata, il frammento di prova (esempio schematico, non un
bundle eseguibile) è:

```json
{
  "source_digest": "<SHA256 PDF verificato>",
  "layout_revision": "<digest layout verificato>",
  "events": {
    "event:<digest identità nuova>": {
      "new_ts": "2026-01-02 08:00:00",
      "time": "08:00",
      "direction": "E",
      "anchor_digest": "<digest ancora verificata nella riga e nella data>"
    }
  }
}
```

Questo frammento deve occupare `request.additions[page_ref]`, con date_changes
vuoto per add-only. Il contratto verifica tutte le entità precedenti identiche,
nessuna rimozione o duplicato, eventi nuovi parser READY, decisioni/revisioni
AI-manuali e disposizioni manuali dei gap invariate. Verifica la coerenza dei
sigilli; non sostituisce la verifica indipendente della verità sul documento.
Il candidato reale sopra non soddisfa il requisito di assenza di perdite: non
è stato creato né eseguito alcun bundle di ammissione.

Incremento successivo: aggiunta documentale puntuale delle quattro occorrenze
Ragusa, con ancora PDF indipendente e provenienza distinta. Dry-run completo e
rollback verificati su copia: +4, nessuna perdita, 110 fonti conservate, solo
due righe Explorer cambiate; LIVE ancora 3541. Contratto, limitazioni e comandi
in [documentary_additions.md](documentary_additions.md). Nessun push/deploy o
applicazione LIVE autorizzati in questo incremento; controllo HTTP ancora pendente.

Incremento Mantova successivo a Ragusa LIVE rev3542 (applicato dal coordinatore):
contratto documentale esteso a conteggio dichiarato e singolo documento/lotto,
con baseline identica obbligatoria per riagganciare prove storiche a revisioni
successive. Sequenza isolata 6+6+6 verificata, zero perdite, 48 fonti precedenti
conservate, 2 candidate multi-ancora HOLD; rollback inverso verificato. Prove
restano rev3542/preview3541. Summary in
`runs/diagnostics/attendance-preview/mantova-additions-3542/summary.json`;
comandi sequenziali e limitazioni in [documentary_additions.md](documentary_additions.md).
29 test mirati passati. Nessuna scrittura LIVE, modifica overlay, push o deploy.

Incremento parser weekday-only: riusata la prova condivisa del calendario
completo, delimitando i giorni alla colonna osservata e bloccando il fallback
numerico delle griglie incomplete/ambigue. Pisa AOUP 2024 p24 Medium passa
da 0 a 46 eventi; multiset data/ora/verso identico ai 46 dell'OCR originale.
Mantova p10 e Ragusa p1 invariati; 49 test passati. Rimane PROPOSAL_ONLY,
separato da documentary_verified e dalle 178 integrazioni operative riportate
dal coordinatore. Dettagli, limiti e artefatti in
[parsers/weekday_only_grid.md](parsers/weekday_only_grid.md). Nessuna nuova
pubblicazione o modifica LIVE/frontend; nessun push/deploy.

Discovery weekday-only completato sul censimento non nativo: 575 documenti,
11.696 scansioni, 105 no_text_no_image HOLD; 14.143 letture esistenti/Medium
esaminate, 9 replay selettivi, 126 secondi, zero errori o pendenti. Otto pagine
ulteriori oltre a Pisa AOUP p24: sei AOUP già protette e due Pisa AUSL p107.
Queste ultime richiedono verifica della data e possibile duplicazione fra PDF
diversi con layout identico; nessuna ammissione automatica. Report e piano in
`runs/diagnostics/attendance-preview/weekday-selective-replay/`, snapshot3551,
baseline/protezioni delle nove candidate ricontrollate invariate a rev3554.
33 test mirati passati, nessuna scrittura LIVE. Comando riprendibile e limiti:
[weekday_selective_replay.md](parsers/weekday_selective_replay.md).

Verifica PDF delle due Pisa AUSL p107 completata: rendering originali identici,
un cartellino logico, tutte le 31 righe controllate; 35 candidati confermati e
4 timbrature stampate aggiuntive, per 39 occorrenze uniche. Risolta sul PDF
l'associazione della data; resta una sola entrata spaiata, segnalata anche dal
documento. Prove e piano aggiornato nella sottocartella `pdf-verification/`
del replay. Baseline controllata a rev3560: zero eventi su entrambe, nessuna
review/source presente. Nessuna modifica LIVE o parser; duplicazione da
gestire in un'unica eventuale integrazione, senza sostituire i PDF originali.

Ammissione successiva autorizzata: LIVE 3561, 39 aggiunte una sola volta,
zero perdite/modifiche preesistenti; documento duplicato e fonti invariati.
Dry-run e rollback verificati, 37 test mirati passati, postcondizioni LIVE
confermate. Explorer pubblicato mostra i 39 eventi; resta il limite UI di
etichetta generica e overlay disattivato. Pagina `REVIEW_REQUIRED`, nessuna
forzatura di revisione. Prove e backup: `weekday-selective-replay/admission-39/`
sotto la cartella diagnostica, contratto in `docs/documentary_additions.md`.
