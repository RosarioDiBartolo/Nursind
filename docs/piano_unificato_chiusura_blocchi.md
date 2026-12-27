# Nursind — piano unificato di chiusura e affidabilita della pipeline

Data: 27 dicembre 2026. Snapshot diagnostico di riferimento: Workspace 3505, 72.590 assegnazioni di pagina (B1 47.740, B2 24.850). I conteggi di consegna vanno riestratti dal Workspace a ogni nuova revisione; 1.939 pagine fisiche aperte e il dato del report Codex, non un nuovo censimento corrente.

## Obiettivi e regole

1. Chiudere prima le pagine concretamente recuperabili dei due blocchi e proteggere la correttezza delle timbrature gia consegnabili; ridurre anche gli errori silenziosi su READY.
2. Usare l'intero patrimonio di evidenze per eliminare i difetti sistematici e rendere la pipeline futura verificabile. Nessun quarto parser, nuovo archivio di produzione o rifacimento integrale dell'OCR.
3. Un'unica coda delle anomalie/obblighi, riuso dei journal esistenti, Workspace come fonte operativa. Mantenere OCR/testo nativo, osservazioni AI e manuali, identita delle occorrenze, revisioni e prove; conservare HOLD per dati illeggibili/tagliati o contestualmente non provati.
4. **Regola operativa vincolante (Rosario, 15:52 del 27 dicembre):** ogni pagina gia rivista da AI o manualmente, anche parzialmente o con lacune residue, resta esclusa da ogni nuova coda operativa: recupero, parsing correttivo, chiusura gap, ammissione di proposte e nuova review. I gap e i confronti rimangono esclusivamente diagnostici; non riaprire la pagina e non cambiare le fonti/decisioni precedenti. Escludere per SHA PDF + numero pagina, alias e storico/receipts, anche review diagnostiche gia acquisite. Se lo storico non e attestato, HOLD. Questa regola prevale su tutte le fasi sotto descritte: i casi storici Codex/Astra/Terra, compresi 9 Pisa e 4 Benevento, servono come regressioni e prove diagnostiche, non come nuove integrazioni operative. Il censimento read-only globale include comunque tutte le pagine.
5. Nessuna chiamata API a pagamento, nuova campagna di review AI o pubblicazione indiscriminata; eventuale review Terra solo sui residui prioritari, dopo decisione sulla quota e autorizzazione. Non inferire data o direzione dalla sequenza. Non aggiungere o eliminare eventi per semplice discordanza.

## Evidenze da riusare (non sommare i campioni sovrapposti)

- Astra: 479 pagine (299 READY casuali per sorgente, 100 challenge, 80 supplementari). 30 difettose, 438 esatte, 11 incerte; 167 timbrature mancanti e 22 occorrenze extra rispetto alle letture adjudicate, inclusi 5 falsi READY nel campione casuale. Dataset ormai esposto per sviluppo: non nuovo holdout.
- Codex50: 50 ulteriori pagine operative mirate, 1.607 letture/frammenti, 1.441 complete, 371 differenze esatte rispetto a Effective su 34 pagine; 85 candidate prioritarie su 20 pagine. 25 occorrenze Effective non riconciliate, 128 senza periodo, 4 date proposte da pagina precedente, 20 cifre dubbie, 14 confini di mezzanotte. Non equivalgono a 371 nuove timbrature.
- Luna/Terra: 10 delle stesse 50 pagine, non 10 ulteriori. Concordanza con il riferimento Codex 136/297 (Luna) e 296/297 (Terra); 65 corrispondenze Terra senza riserve e assenti dalla stessa pagina Effective (31 La Spezia, 26 Caltanissetta, 4 Pisa AOUP, 4 Roma 4). Campione mirato e riferimento AI, non accuratezza generale. L'intersezione con le 85 candidate si calcola per occorrenza, non si presume.
- Benchmark fresco OCR sulle 16 pagine: 13 vere timbrature perse rispetto all'estrazione congelata, tutte su quattro pagine originariamente native; nessun recupero. OpenCV-presegmentazione ha ridotto drasticamente la copertura; usarlo come evidenza di ricerca, non sostituto del motore.
- Replay B2 completato: 1.701 aggiunte e 2.608 rimozioni potenziali Effective, non confermate; fonti AI rappresentate invariate. Replay B1 e visivo globale in corso al 15:19. Pipeline Audit implementata e testata su 479 pagine, 13 firme eseguibili; 915 anomalie di occorrenza non sono 915 bug distinti.

## Fasi operative e criteri di passaggio

### F0 — Congelamento e inventario comune (in corso)

- Conservare replay, visual, gold, coverage obligations e audit; verificare SHA di Codex50 e Luna/Terra (9/9 e 8/8 verificati, dieci casi sottoinsieme dei 50). Importare come evidenza diagnostica `DEVELOPMENT_EXPOSED`, separata dal gold adjudicato e dalla produzione. Identita: blocco/lotto/ref, digest PDF, numero pagina, layout/revision/frame, fonte, occorrenza e riserva. Estendere l'inventario di esposizione; non rispedire le pagine gia lette.
- Completare replay B1 e controllo visivo, ciascuno sul proprio journal; registrare HOLD espliciti e delta effettivi ricalcolati dopo serializzazione. Poi censire coverage obligations e avviare l'audit globale su tutte le 72.590 pagine, comprese READY. Non interferire con i writer attivi con letture SQLite lunghe.
- Uscita: ricevute complete o HOLD espliciti per ogni assegnazione; inventario con separazione fra confermato, candidato, ignoto e gia rappresentato. Non dichiarare complete pagine senza evidenza indipendente.

### F1 — Diagnostica delle evidenze piu forti (in parallelo a F0, solo su fonti isolate)

- Riutilizzare 85 prioritarie Codex e 65 concordanze Terra: unione deduplicata per identita/occorrenza, confronto con Parsed, Effective, altri riferimenti/fonte dipendente, revisione AI/manuale attiva e geometria. Verificare immagine e contesto necessari; distinguere CREATE, UPDATE stesso ID, DELETE/tombstone reversibile, ALREADY_PRESENT e HOLD come ipotesi diagnostiche, non operazioni ammissibili per pagine gia riviste. Le letture di La Spezia e Pisa sono da verificare prima; Caltanissetta e Roma richiedono guardie extra sui giorni/marker. Mai sommare 85+65.
- La Spezia: 4 riepiloghi sospetti con 134 letture complete su campione; verificare classificazione attendance + E/U, non cambiare tutti i riepiloghi. 14:26/14:28 su una riga resta HOLD finche non provato.
- Caltanissetta: 14/22 eventi non corrispondenti trovano ora/verso/ultima cifra giorno ma con decina diversa: verificare fisicamente giorno e periodo, correggere evento esistente se dimostrato, non aggiungere duplicato; un'ultima cifra non e prova di data.
- Catanzaro: 128 letture senza periodo, tenere HOLD finche testata o contesto documentale univoco non provano mese/anno. Benevento: quattro uscite di continuazione, provare precedente pagina e identita. Meyer: distinguere marcatori/qualificatori da ore valide. Roma: rotazione, interferenze grafiche, coordinate e conflitti; non promuovere bassa confidenza.
- Uscita: pacchetto di operazioni esatte verificabili e ledger di esclusioni; nessun calo di eventi validi, nessuna perdita di fonti, simulazione composizione e delta consegna. Pubblicazione solo sotto le guardie di autorizzazione e prova gia previste; nessun import globale delle letture. Se manca prova, mantenere proposta/HOLD.

### F2 — Diagnostica differenziale e censimento per causa

- Unificare nelle firme del modulo `pipeline_audit` le evidenze Astra + Codex/Terra senza rigenerare OCR ne gold. Traccia PDF -> token/box/layout -> Parsed -> Effective -> consegna per occorrenza. Usare le firme esistenti prima di aggiungerne; conservare sintomi e cause distinti. Tassonomia: OCR_MISSING, OCR_CORRUPTED, PARSER_DROPPED, WRONG_DAY, WRONG_PERIOD, WRONG_DIRECTION, WRONG_CLASSIFICATION, AMBIGUOUS_MARKER, DUPLICATE, UNREADABLE, COMPOSITION_LOSS e UNKNOWN. Un'associazione semantica senza localizzazione non prova la causa fisica.
- Firme nuove solo da prove positive/regressioni, generalizzabili: calendario (giorni duplicati/incoerenti e decina sospetta); riepiloghi con righe/colonne E/U; periodo non provato; qualificatori; continuita tra pagine; rotazione/layout non attestati. Applicare a tutti i lotti in shadow; nessuna correzione globale guidata semplicemente dal match.
- Per famiglia produrre B1/B2 READY/REVIEW, pagine e occorrenze confermate e candidate, sovrapposizioni deduplicate, tipo di correzione, costo, quota recuperabile automaticamente vs AI/manuale, esempi e test. Se non c'e un detector affidabile, segnalarlo.
- Uscita: elenco ordinato per bug, impatto e rischio, non solo lista di gap. Peso orientativo: 35% numero di pagine, 30% impatto su timbrature/conteggi, 25% affidabilita, 10% costo. Precedenza a falsi READY e date sbagliate in dati consegnabili.

### F3 — Correzioni software e recuperi mirati

- Una famiglia per volta: prova di causa, test negativi/positivi e regressione, replay isolato sulle pagine identificate, confronto occorrenze e fonti; pubblicare solo correzioni provate e protette. Ripartire dallo stadio responsabile, non da Scan/OCR integrale. Se errore di composizione, correggere la composizione; se token gia presente, correggere parsing/calendario; se manca in regione attestata, OCR locale della piu piccola area sufficiente (token -> timbratura -> riga -> pagina).
- Coverage obligations: processare primo lotto deterministico <=30 regioni, dry run e budget <=900s, bloccare duplicati di letture e frame incompatibili. Estendere solo se produce recuperi veri verificati. Controllo visivo/OpenCV indipendente propone, non certifica.
- Uscita: conteggi guadagni e perdite, reali vs potenziali, prima/dopo per lotto; revisione ai/manuale intatta, regressioni non accettate, diagnostica e checkpoint conservati. Mai attivare globalmente il parser in base al solo guadagno netto.

### F4 — Coda di review residua, Terra mirata

- Riestrarre la coda reale dopo F1-F3; separare recuperabile software, regione leggibile AI, periodo documentale, conflitti (seconda prova), fisicamente tagliato/illeggibile (HOLD/manuale). Escludere rigorosamente dalla prossima coda di review ogni pagina gia revisionata dall'AI o manualmente, anche con lacune residue o osservazioni parziali (regola esplicita di Rosario, 15:31 del 27 dicembre). Usare invece osservazioni salvate e correzioni software; nessun re-invio implicito. Controllare identita fisica SHA PDF + numero pagina, alias e fonti/receipts storici, non solo il flag corrente. Priorita: alta evidenza e grande impatto, raggruppare per famiglia/documento dove serve contesto. Includere falsi READY dimostrati.
- Terra e la scelta esplorativa preferita, non Luna come lettore obbligatorio. Riutilizzare protocollo salvato; coda persistente per pagina, batches piccoli riprendibili, contratto osservazioni v2 + diagnostica separata v3-style, ricevute, progressi, errori, quota, tempi. Rivalutare costi prima di avviare una nuova campagna. Zero nuove API o invii non autorizzati. Non certificare un dato per mera concordanza di modelli.
- Uscita: revisione completa e verificata per ciascun caso o motivazione residua; niente doppio conteggio, niente date/orari inventati, niente riaperture inutili. Conservare le osservazioni valide per l'integrazione con le guardie esistenti.

### F5 — Validazione e chiusura operativa

- Controllare compatibilita e fonti dopo ogni pubblicazione autorizzata; ricomporre Effective, rigenerare conteggi e stato consegna. Misurare pagine aperte residue, guadagni certi, errori corretti, limitazioni e tempi. Validare separatamente dati nuovi da dati gia esposti. Acceptance bridge: test storico congelato + nuovo holdout source-disjoint se necessario; soglie 95% recall difetti, 80% localizzazione fisica, zero veri persi/false READY dichiarati, almeno 50 difettose, 50 controlli leggibili e 50 omissioni fisiche. Se non raggiunte, non attivare un certificatore di completezza; non spendere per aumentare campione se il detector fallisce.
- Integrare nella pipeline ordinaria la sequenza Extract -> Parse -> validazione indipendente -> recupero minimo -> ricontrollo -> pubblicazione protetta. Explorer unico mostra obblighi aperti/chiusi, prove e passaggi, revisioni e singola pagina da rielaborare; nessun secondo catalogo operativo.
- Uscita: report per entrambi i blocchi e lista residua motivata; dire chiaramente cosa risulta pronto, cosa resta aperto e quali interventi sono riutilizzabili. Obiettivo: estrazione corretta e completa, non mero azzeramento artificiale delle review.

## Ordine immediato

1. Lasciare finire B1 e visivo; nessun OCR totale e nessuna nuova review AI. Preparare analisi F1 sui file esistenti senza leggere a lungo i journal in scrittura.
2. Avviare obblighi e audit globale nello stesso percorso documentato; integrare le nuove evidenze come dataset diagnostico distinto, mantenendo le ricevute originali; applicare firme alle 72.590 pagine in shadow.
3. Usare le candidate forti su pagine gia riviste solo per diagnosi e regressione. Correggere/recuperare esclusivamente le pagine mai revisionate con prove e simulazione; solo dopo, misurare e autorizzare l'eventuale review residua Terra altrettanto esclusiva.

## Artefatti e documentazione esistenti

- `docs/pipeline_audit.md`, `docs/coverage_obligations.md`, `docs/acceptance_bridge.md`, `docs/visual_coverage.md`, `docs/full_ocr_pilot.md`, `docs/opencv_before_ocr.md`, `docs/coverage_diagnostics_inspector.md`.
- `runs/diagnostics/astra-coverage-acceptance-20261227/`, `global-parser-replay/`, `visual-coverage-v1-rev3505/`, `pipeline-audit-v1-final-rev3505/`, `codex50-20261227/`, `luna-terra-10-20261227/` (sotto `runs/diagnostics/`). Conservare tutti i manifest e checksum. Nessuna pubblicazione o invio di documenti privati derivante da questo piano.
## Direttiva hardware (Rosario, 27 dicembre 16:49)

- Il PC ha i7-3770, 4 core fisici/8 thread, 32 GB RAM, due SSD SATA. Misure durante le lavorazioni: circa 18 GB disponibili; CPU 11–48%, coda disco C: arrivata a 6 richieste. C: ospita il progetto e il DB; SSD E: ha solo ~6 GB liberi, non trasferire journal o PDF attivi. SSD non equivale a I/O infinito.
- Ottimizzare tempo totale, non numero cieco di worker. Un unico writer per journal; evitare scansioni indipendenti pesanti sullo stesso SSD e file duplicati. Riutilizzare checkpoint, cache e query indicizzate a finestre brevi; niente letture complete ripetute del payload. Raggruppare per sorgente fisica e pagina, leggere/renderizzare una volta e ridurre ROI sovrapposte prima dell'inferenza. Tracciare tempi e I/O effettivi, non stime nominali.
- Priorita normale per elaborazione principale quando il PC non e sotto pressione; secondarie BelowNormal. Nessuna priorita realtime; non terminare processi dell'utente. Se coda disco resta alta, non avviare altre scansioni pesanti. Mantenere UI utilizzabile. Non alterare produttori o journal attivi per inseguire performance.
- Dopo qualificazione delle pagine mai revisionate, OCR locale: confrontare 1/2/4 worker su lotti disgiunti, gia selezionati e comparabili, senza riletture duplicate. Limitare thread ONNX per worker e somma dei thread CPU ai core fisici inizialmente; misurare regioni/min, latenza p50/p95, CPU, RAM e I/O; aumentare solo se cresce il throughput senza degradare evidenze o precisione. Preferire batching soltanto se misurato vantaggioso (il benchmark OpenCV frammentato ha gia dimostrato che batch cieco puo peggiorare). Nessun GPU/acceleratore presunto senza supporto effettivo.
- Per nuovi journal soltanto, valutare scritture transazionali a piccoli batch e WAL dopo test di durabilita/ripresa; non cambiare formato, seal o modalita dei journal attivi. Conservare output in memoria solo quanto serve (RAM disponibile con margine), non duplicare dataset. Misurare prima/dopo ogni modifica.
