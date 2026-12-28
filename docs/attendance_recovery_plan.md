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
