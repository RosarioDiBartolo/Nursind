# F3: preflight e recupero regionale con prova di frame, isolati

**Non e una modifica del Workspace o dei produttori sigillati.** La richiesta
di recupero locale riguarda soltanto la coorte autorizzata, non tutta la
pipeline, ne le pagine gia riviste. L'esclusione storico-review rimane
distinta dalla deduplicazione di precedenti OCR locali. La fase produce solo
ricevute PROPOSAL_ONLY; nessuna chiusura gap, modifica eventi, rotazione
canonica, review o pubblicazione. Non lanciare in parallelo i vecchi comandi
di recovery.

## Risultati realmente misurati

- Ledger iniziale SHA 2db5117db813c6882acfab2cfcb509f56061fcfa3b05443f87a131a3bc60b1a4:
  742 assegnazioni (709 provvisorie, 32 riviste, 1 HOLD). Campione bilanciato
  30/709, tutti trace correnti ma 30 HOLD_UNBOUND_FRAME, zero ROI. Le
  ricevute OCR pregresse sono 9.948 file / 110.767.230 byte; il limite
  diagnostico 64 MiB evita di rileggere il corpo. Non confondere con gli
  archivi AI/manuali. Report `targeted-ocr-preflight/pilot.json`.
- Ledger scoped B1 127 pagine, SHA
  99ac051d646ecb7d4481dd9ab547676466505f9918e559ca2e0e8fc5ee1307aa,
  legato al ledger v2. Nonintersection circoscritta, non certificazione
  globale; `operational_eligible=0` rimane per le operazioni canoniche.
  127/127 rotazione mancante, 27 deskew non nullo, 100 senza dato deskew.
  Le 30 ricevute visual precedenti sono HOLD/unbound (15 provisional);
  non forzano None a zero. Report `scoped-b1-pilot.json`.
- Frame pilot: quattro fonti Pisa AUSL2026 disgiunte. Tutte 4 positive
  secondo `orientation_binding.prove` (esatto checkpoint Extract, hash
  geometria, SHA PDF, 180 gradi controllo negativo, zero relativo a PDF).
  P50: quattro controlli spatial indipendenti indisponibili, HOLD.
  P19: controlli geometrici corrispondenti ma testo fisicamente verticale,
  HOLD recognizer. P51: testo di controllo troppo sbiadito, HOLD.
  P2: 52/52 ancore raster, 4 quadranti, contrasto .9863, negativo 2/52;
  quattro controlli indipendenti non-punch box/label nitidi, verificati
  visualmente solo per la geometria. ID controllo
  d60e34f91b5dc65901f3a731324640f936c80bf160e3ed61d88d877194c1042d.
  Nessuna annotazione timbrature o nuova revisione. 58 atomic candidate
  trace prima della deduplicazione e controllo prior.
- Indice storico consolidato 9.948 file, 216.316 regioni, historical_digest
  8aef54e0dbbc2ae9d0ae484e8b0e7569a4a9effffecd99e2f289ab67987afb32.
  Verificati 136 receipt SHA della sorgente P2 (3.674 regioni della
  sorgente), zero sovrapposizioni sulle ROI proposte.
- **Primo piano `p2-guarded-plan.json` NON eseguire**: area minima
  selezionava quattro token weekday/metadata. Si conserva come prova
  diagnostica, non si ripete l'OCR.
- Nuovo piano clock-priority: 58 ROI uniche, 9 positive del contesto (2
  marker target E/U espliciti, 7 unprefixed/malformed), 49 senza contesto,
  5 rinviate per limite pagina, 4 selezionate. Giorni stampati
  29/16/03/25 febbraio 2016, ciascuna con 9-10 altre ancore U e 18 celle
  giorno di supporto. Nessun evento/direzione/data attribuito automaticamente.
  Il predicato seleziona mese/anno letto nella testata, cella giorno
  numerica esplicita e unica nella riga e nella pagina con almeno cinque
  giorni distinti allineati; orario a forma clock o malformato, supporto
  almeno tre altre righe con marker espliciti E/U nella stessa fascia x,
  senza direzioni contraddittorie. Non si trasformano le ipotesi di
  selezione in data/verso dell'evento. Durate a destra, date/weekday,
  marcatori incerti e assenza di supporto restano HOLD.
- Piano finale `p2-clock-priority-plan.json`: ID
  7ede0c9e0315b831ce3c22005cb37179a3be4970d21f8eef299b7bf798507bab,
  SHA 3d1f81171613d532ce6347fe3bf3e1235ae3955274c975de9110ad0d2e976852.
  Prior seal SHA
  33c590b8f1af43b7f4213c1471db3df950a9a52f190b7e7df42fc73c8e5d1730.
  Dry run reale 10,5 s, zero OCR. 11 test sintetici passati:
  fake reader, reservation/retry, clock lane positiva vs accounting/
  metadata/periodo discordante, upright obbligatorio, alias e prior.

## Comandi (PowerShell dalla radice)

```powershell
$base='runs/diagnostics/unified-closure-20261227/review-history-inventory/candidate-reconciliation'; $out='runs/diagnostics/unified-closure-20261227/targeted-ocr-preflight'
```

Preflight scoped, senza render ne OCR (non ripetere il sample precedente
per mera curiosita):

```powershell
.venv\Scripts\python.exe src/scripts/preflight_targeted_ocr.py --ledger "$base/scoped-b1-pilot-attestation.json" --ledger-sha 99ac051d646ecb7d4481dd9ab547676466505f9918e559ca2e0e8fc5ee1307aa --source-ledger "$base/eligibility-ledger-v2.json" --revision 3505 --limit 30 --skip-report "$out/pilot.json" --visual runs/diagnostics/visual-coverage-v1-rev3505/all.sqlite --out "$out/scoped-b1-pilot.json"
```

Interseca, se disponibile, un journal obblighi **completo** via `--obligations`,
per PK ID delle regioni e trace esatto, non scansione del journal attivo.
Il suo indice fratello `.receipts.sqlite` e confrontato con historical_digest,
metadati/stat di tutti i receipt e SHA dei receipt delle fonti target.

Il frame pilot e eseguibile soltanto in una nuova directory diagnostica
e massimo 4 render/8 fonti prefiltrate; non ripetere i quattro gia eseguiti.
Comando storico:

```powershell
.venv\Scripts\python.exe src/scripts/attest_targeted_ocr_frame.py --scope "$base/scoped-b1-pilot-attestation.json" --scope-sha 99ac051d646ecb7d4481dd9ab547676466505f9918e559ca2e0e8fc5ee1307aa --source-ledger "$base/eligibility-ledger-v2.json" --frame-report "$out/scoped-b1-pilot.json" --revision 3505 --out "$out/frame-attestation-pilot"
```

Costruire una sola volta l'indice storico locale, soltanto quando il disco
e disponibile e **prima** che inizi il census corrispondente. Riusa la DDL
e il produttore esistenti; il census puo fare stat reuse delle stesse
ricevute. Non leggere gli archivi AI/manuali.

```powershell
.venv\Scripts\python.exe src/scripts/index_targeted_ocr_receipts.py --revision 3505 --index runs/diagnostics/coverage-obligations-v1/full.receipts.sqlite --out "$out/prior-index-seal.json" --max-mib 128
```

Piano dry P2 (con indice sigillato). Verificare lo SHA del receipt del
builder da coordinator. Il comando sceglie al massimo 4 ROI disgiunte
con clock context, conserva tutte le differenze nella diagnostica.
Rifiuta deskew, frame ambiguo, stale trace, prior OCR anche in alias,
sovrapposizione di crop padded, in-flight incerto e fonte non autorizzata.

```powershell
.venv\Scripts\python.exe src/scripts/run_proof_aware_targeted_ocr.py --scope "$base/scoped-b1-pilot-attestation.json" --scope-sha 99ac051d646ecb7d4481dd9ab547676466505f9918e559ca2e0e8fc5ee1307aa --source-ledger "$base/eligibility-ledger-v2.json" --frame-report "$out/frame-attestation-pilot/report.json" --control-receipt "$out/frame-attestation-pilot/p2-control-attestation.json" --prior-seal "$out/prior-index-seal.json" --prior-seal-sha 33c590b8f1af43b7f4213c1471db3df950a9a52f190b7e7df42fc73c8e5d1730 --revision 3505 --out "$out/p2-clock-priority-plan.json"
```

Verificare il report `GUARDED_LOCAL_PROPOSAL_PLAN`, conteggio 1-4, receipt
history completo e profilo risorse sano. Solo allora l'esecutore locale
aggiunge `--execute-plan "$out/p2-clock-priority-plan.json" --plan-sha 3d1f81171613d532ce6347fe3bf3e1235ae3955274c975de9110ad0d2e976852`,
cambiando `--out` in un nuovo report. Il coordinator riallinea l'intero
piano e rifiuta qualsiasi differenza. Non eseguire il piano se gia
letto o se reservation esistente. Nessun OCR e eseguito da default.

## Confini esecuzione

Runner isolato perche l'adapter corrente correttamente vieta
`rotation_ccw=None` nella selezione. Non cambia l'adapter/producer.
Usa stessa semantica `atomic_requests/decide/make_identity`,
`CellReader` raw300/contrast450 e `crop_check` per ink-only; usa una
copia effimera del layout con zero soltanto sotto prova indipendente.
Verifica la testimonianza Extract senza rifare il render geometrico;
sotto lease globale verifica scope, receipt inventory, trace e piano.
Persistente reservation fisica globale prima del caricamento del PDF.
Una precedente esecuzione incerta, anche se il piano successivo e
diverso, e HOLD; niente retry automatico. Un PDF sorgente immutabile
verificato in RAM, aperto una volta, stessa pagina e clip; un recheck
SHA prima del commit e predecessor corrente. Un unico writer produce
ricevute compatibili con il namespace `analysis-request-recovery`;
source, trace, controls, plan e prior digest preservati. La reservation
resta come prova monotona; in caso di crash non usa l'assenza di
ricevuta come licenza di rileggere. Prima di ulteriori batch aggiornare
l'indice storico sotto la stessa lease. Non usare il vecchio recovery
CLI in concorrenza: non conosce questa reservation globale.

Tutti i risultati dell'OCR eventuale restano proposte e richiedono
verifica indipendente prima di qualunque uso operativo. Non inferire
data, direzione o assenza dal solo OCR. Misurare i recuperi unici
verificati per minuto, non raw signals o concordanze, e non riaprire
pagine gia reviewed.
