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

`nursind.punch_coverage.v1`, policy `shadow.1`. Identita' e record sono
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
   ereditano automaticamente la data. Una parola malformata non crea un evento.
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
   somma di ancorate e non rappresentate con ruolo pertinente. Con denominatore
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
