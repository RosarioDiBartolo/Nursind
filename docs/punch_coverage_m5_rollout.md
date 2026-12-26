# M5 — protocollo benchmark e rollout controllato (shadow)

**Stato:** benchmark e campioni congelati, integrazione produttiva NON autorizzata. L'obiettivo è estrarre tutte le timbrature reali correttamente e separare l'affidabilità del risultato dalla confidenza del singolo token. Un'omissione fisica/illeggibile non deve essere ricostruita per supposizione. Un candidato, una rilettura concordante o un punteggio di copertura non rappresentano una timbratura convalidata.

## Evidenze già congelate, rev966

| Campione | Estrazione canonica prima del nuovo recupero | Diagnostica indipendente |
|---|---|---|
| Regressione nota, 16 pagine (non holdout) | 391/412 eventi leggibili esatti (94,90%), 21 omessi; 0 extra osservati; 1 pagina parzialmente illeggibile | 4/4 pagine con omissioni SUSPECT, 6/12 altre SUSPECT. Solo 10/21 omissioni localizzate lessicalmente (7 giorno+ora+direzione, 3 ora+direzione), 11 non localizzate |
| Ex holdout 24 READY, ora sviluppo | 854/858 eventi esatti (99,53% descrittivo), 4 mancanti + 4 extra su due pagine con data errata; 9 marker di mezzanotte annotati separatamente, non scambiati per timbrature | M1.1 2/2 pagine errate segnalate, 5/22 altre segnalate, 17/24 INDETERMINATE. M1 originale aveva mancato una delle due; non usare il campione come nuova prova indipendente |
| 45 pagine senza righe, disgiunte dal pilot mirato | 20 cartellini, 20 amministrative, 5 incerte | 18/20 vere attendance con `timecard_without_rows` OPEN, 0/20 amministrative OPEN, 1/5 incerte OPEN; i due cartellini non rilevati restano INDETERMINATE. Sottoinsieme arricchito, non specificità generale |
| 11 omissioni visive gold, bbox verificati | errori reali, riferimento geometrico indipendente | M1 broad candidate cover 10/11, IoU>=0.5 solo 1/11. M2 al budget 0/11 strict, 0/11 center+50% area: **criterio di recupero non raggiunto** |
| M2/M3 replay, M4 staged | nessun nuovo evento o chiusura | M2 import storico 7 celle raw, 5 concordanti; M3 9+8 tentativi distinti, 6 ROI cache, 0 live, resume idempotente; M4 bundle reali 20 pagine e HTTP AVAILABLE su 4 stati terminali, STALE su revisione vecchia; 0 modifiche canoniche |

Non è lecito derivare una curva di precision/recall globale da 16+24+45 pagine sovrapposte o arricchite. Gli eventi sono correlati all'interno di una pagina e di un layout; la valutazione pagina/documento conta separatamente. Una pagina amministrativa senza `timecard_without_rows` non è automaticamente prova di non-attendance. La precisione 100% osservata sul riferimento parziale non dimostra l'assenza di falsi positivi fuori dalle zone leggibili. La precisione M2 di **eventi recuperati** non è misurabile perché nessuno è stato ammesso; la geometria a banda larga non è una lettura puntuale.

Report riproducibile con hash dei report/gold già congelati:

```powershell
$env:PYTHONPATH='src'; .venv\Scripts\python.exe -m core.punch_coverage.benchmarks.report --out runs/diagnostics/coverage-shadow-m1/m5-retrospective-v2.json
```

Il report v1 reale è `runs/diagnostics/coverage-shadow-m1/m5-retrospective-v1.json` (ID `812f764cd59e1f34567f85d0370deb0b94024bd141cb05ba1821590a5ba99a52`); contiene i costi/receipts M3 e M4 effettivi. Le M3 `cached_roi` non sono chiamate reali e `elapsed_ms` non è un timeout hard di OCR. M4 verifica conservazione ID/source su fixture e query reali read-only, non una promozione produttiva né la parità su tutta la base operativa.

## Nuova valutazione indipendente, pre-registrata prima delle etichette

Snapshot SQLite backup `runs/diagnostics/adaptive-coverage-20261226/no-rows-audit/workspace-before-524.sqlite`, revisione 966, aperto `mode=ro&immutable=1`; mai sul writer attivo. Gli unici dati letti nello screening sono metadati `explorer_projection`, identità pagina e parser/layout congelati; per le sole pagine selezionate si congelano le predizioni Parsed/Effective e digest entità/fonti/READY. Nessuna lettura visiva per scegliere i casi, nessun accesso alle etichette nuove, nessuna OCR. I file storici di esclusione sono registrati con SHA; il selettore usa solo identità, non verdetti.

Generazione `runs/diagnostics/adaptive-coverage-20261226/m5-holdout-v1/manifest.json`, ID `e84bf885a30d9b6f9d9480da3e291efb8caf80531c70283d888177ece42dd2ab`;
`predictions-sealed.json`, ID `7f485067fe4365d75382f36e15a5e6185fb6b5d17e1e25f81bd2855f17d722ef`.

- 256/256 PDF SHA, document ref e source alias distinti, 29 lotti, 3 parser method, 9 family proxy fisiche; 1.166 doc, 1.008 SHA, 1.162 alias storici esclusi (11.242 pagine metadata saltate). Il registro comprende audit 1.029, regressioni, ex-holdout, no-row, continuation, B1 e manual AI71. Non si può garantire assenza di esposizioni storiche non registrate; segnalarle e invalidare il campione compromesso.
- Pilot16 su 12 lotti: per blocco 4 READY reference, 2 READY rischio, 2 non-READY challenge. File `blind-pilot.json` contiene solo ID, SHA del PDF, numero pagina, rotazione; non deve essere condiviso con l'annotatore insieme a manifest/predizioni/risultati del detector. Il root conserva le annotazioni indipendenti, senza farle vedere all'implementatore fino al freeze di tutte le pagine.
- Confirmatory240: per blocco 60 READY reference, 30 READY rischio, 30 non-READY challenge. Riservato, **non eseguito né annotato**. Un'eventuale escalation/tuning usando il pilot rende quel pilot development; mai ritarare sul confirmatory dopo averne visto le etichette.
- Seed fisso `20261226-M5-locked-before-labels-v1`; rank SHA su seed, arm, source, ref; top 24 fonti per lotto/arm, una pagina per fonte/arm. Priorità quotazione lotti; READY reference usa solo lotto/rank (non risk score). Challenge bilancia inoltre stato, metodo parser, family proxy layout (`page_kind`, rapporto d'aspetto, rotazione), e rank. Rischio pre-label: gap/issue operativi dichiarati, stato documentale incompleto, fonti non-parser/revisione storica; non sono ground truth. È un campione source-distinct lot-balanced, non casuale semplice per pagina. Registrare distribuzioni dei lotti/stati/metodi/layout e denominatori per ogni arm; non calcolare stima di prevalenza sull'intero blocco senza disegno probabilistico dedicato con pesi.

Il solo M1 shadow sul pilot16 è stato congelato prima di leggere le nuove etichette: `pilot-shadow-sealed.json`, ID `06bc0324fdbfc39f96830abcaf35b1e3c351cf8d2e8378de69d88303c398fd5a`, 16/16 pagine, 6 SUSPECT, 10 INDETERMINATE, 13 timecard_like, 2 tabular_uncertain, 1 absence_hint; 0 OCR/live eventi. Non è stato lanciato M2 sul pilot, né M2/M3/annotazione sul confirmatory240.

### Contratto annotazione e scoring (prima di consultare il gold)

Root congela tutte le annotazioni del medesimo split in un file `nursind.punch_coverage.m5_gold.v1` con `manifest_id`, `revision`, `records`. Ciascuna riga: `sample_id`, `source_digest`, `classification` ATTENDANCE/NON_ATTENDANCE/UNCERTAIN, `complete` booleano, `events` (data ISO, ora HH:MM/24:00, direzione E/U), `printed_midnight_markers` separati soltanto quando realmente marker, `unreadable`/`limitations`, `physical_limitation` esplicito, eventuale `raster_sha256` e `raster_file` con frame e trasformazione documentati. Il PDF hash è riesaminato dal valutatore; i raster locali vengono rehashati se disponibili, altrimenti il rapporto riporta solo il receipt/non verificato. Mai assegnare giorno/direzione da una sequenza se non leggibile. Una scansione fisicamente tagliata resta HOLD_LIMITATION, non imputare come falsi positivi le dovute astensioni, non compensare artificialmente la recall.

```powershell
$env:PYTHONPATH='src'; .venv\Scripts\python.exe -m core.punch_coverage.benchmarks.evaluate --manifest runs/diagnostics/adaptive-coverage-20261226/m5-holdout-v1/manifest.json --predictions runs/diagnostics/adaptive-coverage-20261226/m5-holdout-v1/predictions-sealed.json --gold <gold-congelato.json> --split pilot --shadow runs/diagnostics/adaptive-coverage-20261226/m5-holdout-v1/pilot-shadow-sealed.json --out <nuovo-report-in-runs/diagnostics.json>
```

Metrica primaria: confronto **multiset esatto** (giorno, ora, direzione) di eventi READY visibili nel PDF. Duplicati mantengono molteplicità; una data errata vale una omissione e un extra (non near-match). Marker di mezzanotte ammessi solo se annotati esplicitamente come tali. Contare per Parsed ed Effective: matched/missing/extra verificati; unmatched extra su reference incompleta = unadjudicated; precisione soltanto su reference complete, recall su eventi leggibili noti, non recall assoluta su scansione incompleta. Separare pagine con errore provato, corrette interamente adjudicate e non determinate. Contare false READY (`READY` operativo + errore provato) e READY non adjudicate, sensibilità SUSPECT, SUSPECT in controlli, astensione INDETERMINATE, HOLD/STOP e costo. SUSPECT su una pagina non garantisce localizzazione dell'evento; misurare IoU>=0,5 contro bbox gold, frame/identity verificati, match uno-a-uno; area coperta/center è un indicatore secundario, non precisione di estrazione. L'esecuzione di recupero non viene implicitamente effettuata dal benchmark.

**Potere statistico:** anche zero errori su 20 controlli iid casuali darebbe limite superiore unilaterale 95% ≈13,9%; 120 darebbero ≈2,5%; per <1% con zero errori servirebbero almeno 299 controlli indipendenti iid. Questi sono esempi matematici, non IC validi del campione arricchito. Le sole 16 pagine non certificano la generalizzazione. Includere layout mai visti, scanner/lotto, casi senza bordo, token omessi e date sbagliate in una successiva valutazione probabilistica per doc/lotto; analizzare cluster di errori e intervalli a livello documentale, non sommare ogni timbratura come osservazione indipendente.

## Gate proposti (non delega automatica a pubblicare)

1. **M0/M1 sicurezza semantica:** conservare base immutabile, misurare nuovi falsi READY e false classificazioni, no stato completo da assenza di indizi. Pilot16 è diagnostico; freeze algoritmo prima di usare confirmatory240; controllo indipendente con almeno 50 pagine veramente difettose e almeno 50 negative leggibili, se non disponibili estendere con nuovo registro pre-label. Obiettivo di sensitività SUSPECT ≥95% e analisi di ogni mancato significativo, misura separata delle astensioni (non spacciarla per sensibilità); nessun errore di data/direzione nuovo che passi come completo. Nessuna regressione su un caso gold già esatto.
2. **M2 recupero ROI:** resta bloccato 0/11. Prima di abilitare reread massivo o auto-ammissione dimostrare geometricamente recuperabili almeno 50 omissioni nuove indipendenti (escludere clipping fisico/non leggibile con motivazione) e ottenere ≥80% localizzazione IoU≥0,5 senza allargare a tutta la pagina al cap. Rapportare anche precisione del valore, giorno/direzione legati a prova esplicita, falsi proposti e non risolvibili; nessun valore nuovo promosso automaticamente. Nessun tentativo su `HOLD_LIMITATION`, max 4 ROI/pagina e limiti pixel/attempt/tempo preregistrati; p95 costo locale entro il budget e misurare costo rispetto al layout reuse, distinguendo hit cache, live ROI e non determinabili. Questi target sono gate proposti, non risultati attuali.
3. **M3 checkpoint:** test interruzione, retry, corruzioni e rollback; parità 100% richieste/receipts e nessuna ripetizione di chiamata riuscita. Mock crash già riusciti, ancora da provare un crash reale in ambiente separato senza altri runner. Rivedere p95/cap effettivi; revisione/sha/layout/policy cambiati invalidano la generazione esatta. Nessuna inferenza live in questo benchmark.
4. **M4 sola lettura:** solo dopo approvazione montare il GET dietro auth ufficiale, feature flag default off; test browser su 1 lotto per B1/B2, pagine READY, REVIEW_REQUIRED, HOLD e stale. Nessuna modifica alle proiezioni/stati, ID/manuale/AI invariati; confronto di payload e hash read-only prima/dopo. Rollback immediato disattivando il flag; nessun DB migration/riavvio ora. Su manifest attuale non abilitare: rev966 è storica dopo cambiamenti globali, va generato un nuovo snapshot valido.
5. **Promozione futura in isolamento:** solo dopo i gate, snapshot/backup con SQLite integrity_check, selezione di pagine esatta e operazioni idempotenti in sandbox separata, confronto Parsed/Effective a livello evento, sorgente, ID e conteggi per data/lotti; tutti gli eventi AI/manuali non modificabili salvo istruzione esplicita. Per ogni proposta verificata conservare PDF/layout/raster/ROI/versione/receipt, obbligazione originaria e nuova data direzione esplicite; CAS su revisione prevista. Richiedere e verificare 0 perdita/sostituzioni di identità non autorizzate, 0 detachment, 0 nuove timbrature inaccurate sui gold, 0 classificazioni speculative. Rollback provato prima della pubblicazione; preview per piccolo lotto, poi canary per famiglie diverse e crescita graduale solo se la baseline indipendente regge. Non pubblicare mai una raccomandazione di recupero come esito. Qualunque cutoff superato o discrepanza ID/source interrompe canary e lascia evidenze/limiti; non abbassare il gate per ridurre il numero di review.

Non è stato modificato nessun file del motore operativo, proiezione, parser, API attiva o DB; i benchmark vivono in sottopackage separato. Tutti i risultati sono storici/shadow. Il saldo dei crediti e i due recuperi OCR in corso restano estranei a questo test.

## Esito nuovo pilot16 (post-freeze, nessuna ritaratura)

Gold indipendente normalizzato `pilot-gold-normalized-v2.json`, SHA256
`81ac116e260478d377930d9814c59f11d6f6686a7b5dc66270a19ef607731284`, con
3 ledger indipendenti attestati. Il valutatore ha verificato 16/16 SHA PDF
cache, 16/16 SHA raster, 3/3 ledger e l'identità di ogni pagina. 14 attendance
(5 realmente vuote), 2 non-attendance, tutte complete rispetto alla regione
timbrature, 312 eventi reali + 11 marker annotati separatamente. Nessuna
limitazione fisica nel contenuto di interesse; i clipping contabili non sono
scambiati per assenza di timbrature.

| Metrica pilot indipendente | Parsed | Effective |
|---|---:|---:|
| Eventi esatti | 258/312 (82,69%) | 300/312 (96,15%) |
| Omissioni | 54 | 12 |
| Extra confermati (marker esclusi) | 0 | 0 |
| Pagine con errore provato | 2 | 1 |
| Pagine difettose SUSPECT | 1/2 | 0/1 |
| Pagine difettose INDETERMINATE | 1/2 | 1/1 |
| SUSPECT senza errore provato sul rispettivo stage | 5/14 | 6/15 |
| READY operative senza errore osservato | 12/12 | 12/12 |

- `m5-068`, Grosseto p23: 42/42 mancanti da Parsed, tutte rappresentate in
  Effective; M1 SUSPECT. Non contare come falso positivo del detector tout court:
  ha trovato una mancanza di Parsed, già risolta dalla composizione.
- `m5-091`, Ravenna p54: 4/16 eventi sia Parsed sia Effective; 12 mancanti,
  M1 INDETERMINATE, pagina già non-READY. Nessuna nuova falsa completezza,
  ma sensibilità insufficiente a rilevare esplicitamente omissioni effettive.

Valutazione `pilot-evaluation-v1.json`, ID
`90ab7fe97c854f6b7bd52794b971c1718f242158a711bc9c0ec6ec27636d8c69`.
La precisione osservata 100% in 16 pagine non compensa la recall incompleta.
SUSPECT è page-wide e può riguardare Parsed o OCR anche con Effective esatto.
Zero false READY tra 12 osservate è un risultato descrittivo, non validazione
statistica; il pilot non raggiunge il gate M1/M2. Nessuna correzione di questi
casi, tuning, OCR o pubblicazione è stata effettuata dal benchmark. I dati
pilot diventano sviluppo se usati in futuro per correzioni. Il confirmatory240
resta intatto, senza annotazioni né esecuzione.

Verifica software M5: 63 test mirati M1–M5, Ruff e `git diff --check` OK.
Le due rigenerazioni del report retrospettivo v1/v2 hanno SHA256 identico
`3aea3756c66c20c2cf53d49878c5dfdf22cb91fe003620a23d0601fad990193f`.
