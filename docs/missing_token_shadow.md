# Diagnostica shadow delle omissioni OCR senza token

Il prototipo localizza gruppi di segni compatibili con testo nel PDF e li
confronta con la geometria di un layout OCR congelato. Restituisce una bbox
aderente all'inchiostro, un punteggio euristico di confidenza geometrica e
l'evidenza usata. Righe vicine, ripetizioni in colonna e passo regolare
contribuiscono al punteggio. La geometria funziona anche senza righe, colonne
o OCR a disposizione, purché il layout attesti esplicitamente zero token.

La segmentazione attenua la retinatura, rimuove i filetti lunghi e raggruppa
componenti compatibili per altezza, baseline e distanza. Una coppia di piccoli
segni sovrapposti verticalmente può collegare due gruppi di glifi ravvicinati.
Qualunque token con intersezione positiva sulla bbox, anche a bassa
confidenza, esclude la proposta. Geometria incompleta o incoerente rende la
pagina non valutabile. Le intestazioni del layout e i clock già riconosciuti
forniscono indizi per distinguere il contesto di timbratura, il contesto
contabile (per esempio Mensa o Riepilogo) e il testo generico. Il punteggio
ordina evidenze visuali e non è una probabilità di omissione o timbratura.

Una scansione degradata, il limite sulle componenti o un possibile taglio al
bordo producono `HOLD_LIMITATION`. Nel caso del bordo, il report può conservare
le bbox leggibili all'interno. La presenza di candidati giustifica soltanto un
approfondimento. In assenza di candidati l'esito è `INDETERMINATE`, anche su
raster bianco. Nessuna proposta contiene ora, data, direzione o un evento.

## Contratto di replay

Il runner usa solo PDF locali nel deposito `runs/sources/<sha256>.pdf` e un
manifest JSON esplicito con schema `nursind.missing_token_shadow.input.v1`.
Ogni record contiene `sample_id`, i campi di `contract.Identity` in
`identity` (escluso l'ID derivato) e il layout originale in `layout`. Il
fingerprint del layout deve coincidere con `layout_revision`. Per eventuali
limitazioni fisiche già documentate si può fornire `physical_limitation` con
valore `clipping` o `degradation`. Il runner verifica SHA PDF, pagina,
dimensioni e rotazione, e calcola l'hash del raster in grigi. `bbox` è normalizzata in
`upright_layout_normalized_top_left` e `bbox_upright_points` usa lo stesso
frame orientato in punti PDF, con origine in alto a sinistra. `raster_box`
usa pixel con estremi destro e inferiore esclusi.

Il replay elabora al massimo 32 pagine, un solo thread OpenCV, fino a 180 DPI,
12 milioni di pixel e 128 MiB per sorgente PDF. Il report viene pubblicato in
un nuovo JSON sotto `runs/diagnostics`. L'uscita predefinita e quella verbose
sono sintetiche. `--json` stampa il report integrale e i log rimangono su
stderr. Codici di uscita 0 per successo, 2 per esito parziale con hold o errori
su parte del campione, 1 per fallimento e 130 per interruzione.

```powershell
$env:PYTHONPATH = 'src'
python -m core.punch_coverage.missing_token_cli --runs runs --manifest runs/diagnostics/missing-token-shadow-dev/input-v1.json --out runs/diagnostics/missing-token-shadow-dev/shadow-replay.json
```

Il comando presuppone che l'ambiente Python includa le dipendenze Nursind.
Da un worktree separato, usare il suo `src` e passare il percorso assoluto
della cartella locale `runs` e dei due JSON. L'input di replay contiene
layout reali e va tenuto nell'area locale ignorata da Git.

## Benchmark di sviluppo

31 pagine, con 16 regressioni dello snapshot immutabile rev966, 12 pagine
amministrative di PDF distinti già classificate in un ledger visuale e
3 pagine B1 con 7 celle vuote già verificate su raster hash-bound. Per le
celle vuote, il replay ha usato il PDF originale con layout a zero token
costruito per il controllo. Le annotazioni erano già disponibili prima della
diagnostica. Una finestra aggiuntiva della regressione ruotata è stata
annotata sul raster sorgente con righello e senza mostrare token o proposte.
Le etichette sono entrate solo nella valutazione dopo il replay. Il
confirmatory240 è rimasto riservato.

| Misura | Esito |
|---|---:|
| Bbox gold storiche con zero intersezioni OCR | 5/11, tutte sulla stessa pagina |
| Localizzazione stretta a IoU ≥ 0,50, match uno a uno | 4/5, IoU 0,862–0,910 |
| Match con centro del gold incluso e almeno il 50% di area gold coperta | 4/5 |
| Finestra annotata con inventario completo | 10 gruppi visivi, 4 senza token |
| Finestra annotata con IoU ≥ 0,50 | Recall 3/4, precisione 3/3 |
| Celle vuote verificate | 0/7 intersezioni, anche parziali |
| Pagine amministrative valutate | 0 candidati in 10/10, con 1 hold e 1 errore fuori dal denominatore |
| Intero replay finale | 26 esiti valutati senza hold, 4 hold, 1 errore |
| Tempo del replay | 9,8 s totali, mediana 211 ms/pagina, p95 997 ms, massimo 1.212 ms |
| OCR nuove, chiamate remote e costo pagato | 0, 0 e 0 |

Sei bbox storiche avevano almeno un token sovrapposto e sono fuori dal
denominatore di questo rilevatore. Il replay iniziale che conservava le bbox
interne sui tagli aveva localizzato 0/5 a soglia stretta. Il filtro contro la
retinatura e il raggruppamento con segni accoppiati sono stati sviluppati sulla
stessa regressione del replay finale. L'omissione ancora mancata presenta
inchiostro fuso vicino al separatore e un frammento con IoU 0,180. I quattro
match sono evidenza interna di una pagina in hold per possibile taglio al
bordo. Fuori dalla finestra annotata, i candidati senza match non hanno
un verdetto esaustivo. La precisione 3/3 descrive soltanto la finestra, che
si sovrappone al campione già noto. Nel controllo amministrativo una pagina
ha superato il limite sulle componenti e un'altra aveva geometria token
fuori frame. I risultati non stimano prestazioni su altri documenti o lotti.

I dettagli locali sono in
`runs/diagnostics/missing-token-shadow-dev/{input-v1,reference-v1,blind-window-v1,shadow-v3,metrics-v3}.json`.
Il riferimento registra i digest dei materiali storici e lo scoring conserva
gli IoU per bersaglio, le associazioni uno a uno, gli errori e i denominatori.
SHA256 `metrics-v3.json`
`057bf0401d007c2b843e0f171615ea8071604dd80f35c66db59de8e467a0366a`.
SHA256 `shadow-v3.json`
`746f92318f68038f0d2372662fb310c06753b278f22e3670db6f375611a4f784`.

## Possibile collegamento a M2

Il benchmark non supera il gate per un recupero operativo. Servono omissioni
senza token su nuovi PDF e famiglie, con regioni verificate anche per i falsi
positivi. Una futura selezione M2 può usare soltanto le bbox a contesto
compatibile, riunire candidati sovrapposti, scartare gli hold e rispettare i
limiti di ROI, pixel, tentativi e tempo del protocollo M5. Un checkpoint può
vincolare riuso e retry a SHA PDF, pagina, orientamento, layout, hash raster,
bbox e versione della politica. L'eventuale rilettura va registrata come
evidenza aggiuntiva alla quale applicare i controlli esistenti prima di
qualsiasi decisione sugli eventi. Il runner shadow non usa Workspace, Parsed,
Effective o le lacune operative e non avvia M2.
