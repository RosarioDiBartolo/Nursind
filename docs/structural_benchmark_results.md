# Esperimento OCR strutturale B1–B4 — risultati, 23 dicembre 2026

## Decisione sintetica

**Adottare come prossimo candidato il recognizer diretto su crop di celle
fisicamente localizzate e validate, non la segmentazione integrale del
cartellino come sostituto dell'OCR full-page.** È necessario ancora migliorare
la localizzazione automatica di righe/colonne/celle e la selezione dei gap.
Una lettura regionale è evidenza aggiuntiva: il full OCR e gli eventi validi
restano intatti finché una correzione non è corroborata. Nessuna modifica
operativa Extract/Parsed è stata applicata durante l'esperimento.

## B1 — dataset e ground truth

Commit `1fb689d`, `benchmarks/structure-b1-v1/manifest.json`:
40/40 raster PNG hash-bound a 150 DPI, 8 pagine per 5 strati **proposti**,
scelte da 71 candidate locali. 5 pagine con geometria verificata parziale
(45 elementi: 5 regioni, 10 righe, 10 colonne, 20 celle). Nessuna pagina ha
un riferimento geometrico completo. Catanzaro/Latina in lista supplementare
pending-source (originali non reperiti nelle cache ispezionate), non hanno
consumato la quota. Fonte e annotazioni immutabili/versionate; nessun dato
reale committed.

**Correzione append-only:** durante la lettura indipendente di crop esatti,
la pagina mixed `00a19d78998545778a76` mostra che le celle `r2c1` e `r2c2`
precedentemente etichettate vuote contengono `07:04` e `14:30`. Revisione 2
append-only, identity `f5a50b354b96c636a7cf6896d196fb47d277153c7d11841066f06d52704a5b6d`,
precedente `d123ae93d3421e78703a7df904eb0fd5a4e833bec6e2b5d9ac1ca324c8e33c21`.
La geometria non è cambiata. Ora 37 clock/event observations verificati
parzialmente su 2 pagine; 2 pagine con vuoti verificati, 6 revisioni totali.
Le ricevute storiche B2/B3/B4 restano legate alla revisione 1: non ricalcolare
retroattivamente metriche su riferimento mutato. È anche un risultato del
benchmark: una cella apparentemente vuota su thumbnail non è necessariamente
vuota nel raster esatto.

## B2 — segmentazione (commit `a0481f0`)

`benchmarks/structure-b2-v1/report.json`: confronto S1 morfologia, S2
proiezioni/componenti, S3 ibrido su raster congelati. IoU ≥ 0.5 sui soli
riferimenti geometrici verificati parziali:

| Metodo | Regioni | Righe | Colonne | Celle |
|---|---:|---:|---:|---:|
| S1 morfologia | 1/5 | 0/10 | 0/10 | 0/20 |
| S2 proiezioni/componenti | 4/5 | 8/10 | 0/10 | 0/20 |
| S3 ibrido | 3/5 | 4/10 | 0/10 | 0/20 |

S2 è il miglior candidato attuale per regioni e righe; nessun metodo dimostra
ad oggi colonne/celle affidabili. S4–S6 dipendenze/modelli non disponibili
localmente, nessun download. Non calcolare precisione/F1 globale su gold
parziale. I metodi B2 forniscono proposte, non una griglia certa.

## B3 — OCR (commit `78985c1`, `ec145ff` e follow-up mirato)

5 pagine stratificate con annotazioni, OCR RapidOCR locale, un worker/ONNX
1 thread; nessun servizio a pagamento. O0 e O2–O7 usano gli stessi raster
B1. O1 reale della pipeline non eseguibile in modo equivalente sul raster
congelato (DPI/adattività/preprocessing); O1b confronta esclusivamente gli
output storici salvati con PDF/page hash corrispondente. Non attribuire a O1b
latenza inventata né confrontare direttamente i tempi.

| Strategia | Esito sui 5 casi | Tempo totale (escluso setup) | Clock-value gold storico (35 parziali) |
|---|---|---:|---:|
| O0 full | 5 complete | 137,96 s | 31/35 |
| O2 regioni S2 | 5 complete | 137,70 s | 30/35 |
| O3 gruppi righe | 2 complete, 3 partial | 218,56 s | 19/35, limite inferiore |
| O4 righe | 5 partial | 232,10 s | 10/35, limite inferiore |
| O5 colonne manuali oracolo | 5 complete nel piccolo perimetro | 104,66 s | 16 valori corrispondenti |
| O6 celle manuali oracolo | 5 complete nel piccolo perimetro | 35,12 s | 0 valori corrispondenti |
| O7 celle manuali direct rec | 5 complete nel piccolo perimetro | 2,13 s | 4 valori corrispondenti |

35 tentativi del pilota O1–O7: 22 success, 8 budget partial, 5 O1 skip
intenzionali, 732,6 s wall. I valori sono match multiset di orari testuali,
**non eventi datati/diretti**, nemmeno precisione sugli orari (durate e valori
non annotati possono apparire come clock). O5/O6/O7 sono oracoli geometrici,
non strategie automatiche confrontabili con la pagina intera. Su Grosseto:
O1b 32/33, O0 29/33 (30,64 s), O2 28/33 (26,09 s); O3/O4 parziali 17/33 e
8/33. O2 non guadagna complessivamente e può perdere valori presenti; O3/O4
più lenti e frequentemente incompleti con budget. **Gate: non estendere
questi metodi alle 35 pagine non annotate senza nuova evidenza positiva.**
Un'espansione puramente temporale non misurerebbe bontà del riconoscimento.
O8 fallback esplicito O0 (5 receipt originali, zero chiamate extra).

Report locali: `benchmarks/structure-b3-baseline/report.json`,
`structure-b3-pilot/report.json` e `summary.json`,
`structure-b3-saved/saved-pipeline-report.json`,
`structure-b3-adaptive-fallback/report.json`.

### Conferma indipendente su 30 crop visivamente verificati

Tre pagine (Grosseto borderless/mixed, Pisa AOUP), 20 orari positivi e 10
controlli negativi (celle vuote/date/non-time). Bbox **identici e senza
padding** tra O6 (detector+recognizer) e O7 (recognizer diretto). 60/60
chiamate completate, nessuna richiesta remota, 59,4s wall. Gold verificato
visivamente sui crop esatti, non derivato dal parser.

| Strategia | Orari esatti | Clock falsi nei controlli negativi | Testo esatto | Tempo |
|---|---:|---:|---:|---:|
| O6 detector + rec | 0/20 | 0/10 | 7/30 | 51,36 s |
| O7 solo recognizer | **17/20 (85%)** | **0/10** | 26/30 | **2,158 s** |

23,8× più rapido nel piccolo campione; 30 detector calls vs 0, recognizer
calls 6 vs 30. O6 non individua il testo sui crop stretti, non è un confronto
con O0 full-page. O7 legge ad es. `07:59 o` correttamente in ~0,06 s nel
crop senza padding; tre errore residui su Grosseto sono `1.4, 12`, `6, 53`,
`20, 5.3` rispetto a 14:12, 06:53, 20:53. Nessuna normalizzazione indovinata
per alzare il numero; eventuale recupero lessicale va validato separatamente.
Non generalizzare il 0/10 falsi a tutto il blocco: campione negativo piccolo.

```powershell
py src/scripts/benchmark_structure_ocr.py benchmarks/structure-b1-v1 benchmarks/structure-b2-v1 benchmarks/structure-b3-targeted --targets benchmarks/structure-b3-targeted-selection/verified-targets.json --resume
```

Report `benchmarks/structure-b3-targeted/report.json`, gold locale
`benchmarks/structure-b3-targeted-selection/verified-targets.json` e crop
contact sheet (personali, non Git). Test B3 5/5, incluso fake engine per
falsi clock negativi e resume senza nuove inferenze; pilot e conferma reali.

## B4 — gap visivo (commit `8de81d5`, `6b6f8c8`)

`benchmarks/structure-b4-v1/report.json`: analisi 40 geometrie, 229 regioni
PRESENT, 10 EMPTY, 1.876 NOT_RUN per mancanza di evidenza input OCR/idoneità.
Controlli sintetici: TP 8, FP 0, FN 2, TN 74 (recall 80%, FPR 0 solo sui
controlli). Nessun clock realmente mancante verificato nel pilot, quindi
recupero reale `NOT_RUN_no_true_missing_gold_clock`.

Synthetic deletion su crop reale `r1c2` 07:59: baseline aveva token fuso
`00:00 o 07:59 o`, dunque **non** clock già perso. Il veto di sovrapposizione
non ha generato automatic recovery. Forzata lettura indipendente O7 già
eseguita nell'oracolo B3: 07:59 corretto in 0,1032 s, detection_triggered=false,
automatic_recovery=false. Esito dimostra capacità del recognizer, **non**
recupero automatico riuscito. La successiva correzione append-only delle
celle `r2c1/r2c2` non modifica questa receipt storica; i controlli oracle
relativi ai vecchi vuoti non devono essere interpretati usando la nuova gold.

## Raccomandazione e gate operativo

1. Validator immagine→layout: struttura/ink *attesa* da evidenza indipendente,
   token *effettivo* o mancante, bbox, digest, revisione e reason code comune.
   Gap visivo candidato, non inventare data, ora o direzione.
2. Validator layout→events: candidati testuali e celle *attesi* rispetto agli
   eventi *effettivi* (ancorati), separando perdita OCR da parser e conflitti.
3. Se bbox cella/porzione è verificabile e ink credibile, provare recognizer
   diretto piccolo e limitato; se testo/valori non concordano, mantenere gap.
   Non sostituire i token full-page già validi. Crop/ritentativi solo come
   evidenze aggiuntive, con provenienza e confronto raw/normalizzato.
4. Fallback full-page o review quando il layout è ambiguo, la cella non è
   localizzata o il budget termina. L'orchestratore dovrà rispettare digest,
   profilo, versioni, checkpoint e CAS, non riavviare OCR interi lotti.
5. Prima di attivare operativamente, ampliare gold di geometria/celle e test
   reali su gap visuali confermati; misurare false aggiunte, conservazione
   eventi corretti e tempi. Niente promesse di recupero automatico basate
   unicamente su un test sintetico o 20 clock crops oracolo.

Nessun servizio riavviato, nessun OCR su lotti operativi, nessun write su
Workspace, nessun dato personale pubblicato o commit di fixture reali.
