# B3 — confronto OCR su raster congelati

B3 legge gli stessi PNG B1 (150 DPI, SHA256 verificato), predizioni B2 sigillate
e riferimenti indipendenti B1. RapidOCR locale, ONNX 1 thread intra-op/1
inter-op, un solo worker. Nessuna modifica Extract/Parsed, nessuna richiesta
AI o download di modelli durante il test. Le ricevute per caso/metodo
contengono `tokens` con testo, confidence, bbox normalizzato globale e
provenienza crop; non sono timbrature semantiche. Il report aggregato omette
il testo e gli orari individuali.

## Strategie

- O0: OCR full-raster, detector + recognizer.
- O1: pipeline regionale reale non riproducibile con raster identico (render
  adattivo, orientamento, preprocessing e retry DPI). Skip esplicito, non una
  variante approssimata spacciata per baseline.
- O1b: confronto read-only degli output Extract salvati sulla stessa identità
  PDF/pagina. Misure testuali; geometria solo se rotazione e dimensioni
  compatibili. DPI/processo storico non comparabile e nessuna latenza OCR nuova.
- O2: ciascuna regione B2 S2; O3: gruppi di 6 bande-riga B2; O4: singole
  bande-riga B2. Le regioni sono proposte, non strutture certe.
- O5–O7 **oracolo**: sole colonne/celle manuali parzialmente verificate B1;
  O7 invoca RapidOCR `use_det=False,use_cls=False,use_rec=True` (API locale
  verificata). Bbox del riconoscitore diretto = estensione crop, non box testo.
  Non confrontare metodi oracolo come strategie operative.
- O8: fallback O0 esplicito. B2 non ha verificato colonne/celle sufficienti
  per un recupero automatico visivo affidabile; non fingere un ibrido operativo.

## Uso

```powershell
py src/scripts/benchmark_structure_ocr.py benchmarks/structure-b1-v1 benchmarks/structure-b2-v1 benchmarks/structure-b3-baseline --strategy O0_full --max-calls 1 --budget-seconds 45 --resume
py src/scripts/benchmark_structure_ocr.py benchmarks/structure-b1-v1 benchmarks/structure-b2-v1 benchmarks/structure-b3-pilot --strategy O1_production_regional O2_table O3_row_groups O4_rows O5_columns_oracle O6_cells_oracle O7_direct_cells_oracle --max-calls 40 --budget-seconds 45 --resume
py src/scripts/benchmark_structure_ocr.py benchmarks/structure-b1-v1 benchmarks/structure-b2-v1 benchmarks/structure-b3-saved --saved-pipeline
```

Default: solo 5 pagine annotate; `--all` estende alle 40. `--segmentation`
permette S3 come controllo. Il budget viene verificato fra chiamate OCR (una
chiamata in corso non viene interrotta); i crop non processati sono segnalati
come `partial`/`budget_exhausted`. `--resume` riusa solo ricevute coerenti con
raster, predizione, riferimento, implementazione, configurazione e budget.
Ogni caso produce ricevuta atomica e il report aggiorna incrementale; i log
INFO riportano progresso e heartbeat. Perdita geometria = skip esplicito.
Non chiamare la pipeline operativa da questo script.

## Metriche

- Clock value coverage: multiset degli orari esplicitamente leggibili con
  separatore (nessuna inferenza da cifre isolate, valori durata o OCR numerico
  ambiguo). Anche un orario testuale può essere una durata: non chiamarlo
  evento validato. Orari uguali deduplicati soltanto su box fortemente
  sovrapposti; letture conflittuali non entrano nel matching, ma restano
  nell'evidenza.
- Cell-anchored clock coverage: match del valore osservato nella cella gold
  con sovrapposizione geometrica. Non inferisce giorno/direzione; OCR diretto
  ha solo bbox del crop. Day-reading: giorno esplicito letto sul bordo sinistro
  di una riga gold; non ricostruisce giorni assenti.
- Gold B1 parziale: mai precisione/F1 evento, né conteggio falsi positivi fuori
  dal perimetro annotato. Righe/orari non localizzabili separati da quelli con
  ancoraggio. Confronti O3/O4 parziali per budget non equivalenti a tutta pagina.
- Wall seconds per caso/strategia, setup separato, detector/recognizer calls
  (recognizer = invocazione con testo o diretta, non numero di parole),
  tempi interni engine quando esposti. Nessuna latenza fittizia per O1b.

## Conseguenza per l'architettura (non ancora operativa)

Separare due validatori indipendenti, con lo stesso contratto minimo di gap:
identità PDF/pagina, revisione layout, bbox/ancora sorgente, `expected` (prova
positiva della struttura), `actual` (evidenza letta/prodotta), reason code,
certezza/provenienza e stato candidato/confermato. Non mescolare aspettativa
con il risultato effettivo.

1. Immagine → Layout: geometria/riga/cella attesa rispetto a ink visibile e
   token OCR reali, omissioni/discordanze esplicite; non creare orari dai pixel.
2. Layout → Events: candidati testuali e ancore fisiche indipendenti dal
   parser, confrontati con eventi Parsed e date/direzioni effettivamente
   risolte. Un OCR buono non implica parser corretto, e viceversa.
3. Recupero regionale come evidenza *aggiuntiva* sul gap, non sostituzione del
   risultato full-page: conservare originali validi, provenienza e confronto
   per cella; letture discordanti diventano review, non correzioni automatiche.
   OCR diretto è un'opzione solo per bbox cella verificabile. Se geometria
   insufficiente o budget esaurito, fallback alla lettura intera e gap aperto.

L'orchestratore di scelta e applicazione delle strategie viene dopo B2/B3/B4
con regressioni dimostrate; nessuna modifica a Extract/Parse da questo test.
