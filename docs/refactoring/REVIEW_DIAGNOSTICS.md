# Follow-up · Diagnostica e riduzione delle review

Le osservazioni iniziali provengono da Explorer sul Blocco 1. Gli esiti delle verifiche sono registrati in [STATUS](STATUS.md). Non riportare nomi, identificativi o URL di documenti reali nei commit. Conservare i riferimenti ai campioni in un manifest locale non versionato. Le schede S2/S3 mantengono la parità delle migrazioni già avviate. I cambi funzionali sono follow-up versionati.

## D1 · Extract: orientamento (follow-up S2)

Osservato in Pisa AOUP/2026: pagina con tabella ruotata e ricostruzione illeggibile. Non è ancora dimostrato che sia stato usato OCR invece del text layer nativo.

Codebase verificata:
- `src/core/documents/ocr_options.py`: auto_orient=True, orientation_strategy=legacy di default; adaptive disponibile. Verificare configurazione effettiva del lotto e versione artifact.
- `documents/ocr.py::_recognize_page`: raster, oriented(), try_rotations(), preview ridimensionata a massimo 1800 pixel, scelta full-pass; fallback dopo 0° condizionato a days < 6, (words >= 25 oppure zero) e median < 75. Quindi 1–24 parole o confidenza mediana alta possono impedire il retry: ipotesi da testare, non causa accertata.
- `documents/ocr_orientation.py::sideways_candidates` ordina 90/270 tramite distribuzione dell'inchiostro, non prova l'orientamento; confident_rotation richiede rotation_improves e median >=65.
- `documents/ocr_structure.py::rotation_improves` richiede almeno 6 giorni ordinati oppure almeno 3 giorni e titolo, incremento di almeno 3 giorni e miglioramento struttura/titolo. Può non accettare tabelle brevi o movimenti non mensili.
- Il profiling registra pdf_rotation, orientation_candidates, orientation_reason, orientation_direct_attempted/accepted, orientation_fallback, selected_orientation_ccw, deskew_degrees. Verificare anche coordinate e revisione layout.

Diagnostica: confrontare native, automatico legacy/adaptive e OCR forzato 0/90/180/270 a parità di DPI/preprocessing; se manca opzione forzata aggiungerla al benchmark, non alla produzione per default. Registrare metodo scelto, motivo di scarto, giorni/righe, orari, eventi corretti rispetto a ground truth, mediana, tempi e numero inferenze. Verificare rotazione PDF già applicata dal raster, testo nativo corrotto, coordinate e overlay. Test sintetici per tutte le rotazioni, tabelle brevi, pagine orizzontali corrette e non attendance. Correggere solo il ramo dimostrato difettoso; evitare OCR integrale del blocco. Riutilizzare checkpoint compatibili e rielaborare esplicitamente le pagine target.

## D2 · Parse: rilevanza e confidenza (follow-up S3)

Applicare C3.1 prima dei gap periodo. Pagine senza periodo, righe e timbrature di La Spezia: verificare estrazione affidabile e assenza di segnali incerti. Una singola timbratura riconosciuta basta per ATTENDANCE.

Codebase verificata: `events/extraction/page_evidence.py::analyze_page/validate_page`, `page_relevance.py::accounting_document`; attuale classificazione basata anche su titoli, colonne, parole chiave e famiglie contabili. `semantic/ocr_gaps.py::ocr_issues` genera low_confidence_date_or_clock per confidenza numerica 0 <= c < 65 e token data/orario rilevante. Rilevanza = indice collegato OR intera candidate_line OR regex E/U: quindi durate contabili nella stessa riga possono generare gap. Non controlla che evento sia già validato. `documents/rapid_ocr.py::layout_from_readings` scala confidenza a 0–100; frammenti di orario uniti usano il minimo. Verificare granularità effettiva delle letture e ancore nel campione, non assumere confidenza per carattere. `tests/test_functional_page_state.py` attesta E07:58 al 48% come gap, orario nudo non ancorato escluso, giorno a bassa confidenza segnalato.

Limitare i gap alle ancore pertinenti (data, periodo, punch, segnale incerto credibile), escludere durate contabili provate geometricamente; preservare segnali non risolti. Rendere soglia configurabile/versionata con default 65 fino a benchmark; non abbassarla alla cieca. Conservare confidenza grezza, motivo, ancore e versione. Test: orari contabili a bassa confidenza sulla stessa riga, punch valido ma incerto, data incerta, clock impossibile, frammenti e conflitti. Confrontare conteggi per motivo, falsi positivi e falsi negativi.

## D3 · Composition: periodo e gap OCR (S4)

Osservato: periodo marzo 2021 incompatibile con giorni della settimana, giugno 2021 indicato come corretto; pagina successiva di altro periodo, quindi ordine pagine non è prova. Altre pagine con eventi validi e low_confidence_date_or_clock sovrapposti.

Codebase verificata: `semantic/gap_calendar_override.py::calendar_override_proofs` usa testimoni AI accettati, review ok, ancore e date concordi; non è un recupero deterministico autonomo del periodo. `semantic/gap_impact.py::date_cause` e `gap_diagnostics.py` distinguono weekday mismatch. `semantic/ocr_gaps.py::reconcile_ocr_gaps` richiede decisione added/updated/confirmed, evento READY unico e intersezione indici; chiude COVERED con ai_confirmed_ocr_token. La validazione parser da sola non basta.

Riutilizzare le API esistenti: strategia deterministica di periodo con candidati limitati da intestazione/anno osservato, calendario, giorni del mese e altre prove indipendenti. Il calendario da solo non identifica mese/anno; in caso di alternative plausibili mantenere gap. Recuperare eventi scartati solo da evidenze ancorate; non inventare eventi. Registrare periodo originale, alternative, prove, decisione, eventi e gap dipendenti. Strategia OCR: distinguere incertezza data, ora, direzione e conflitto; conferma indipendente o corroborazione forte, non semplice sintassi valida o media pagina. Non chiudere gap solo perché sovrapposto a evento READY. Verificare anche che la riconciliazione esistente non copra un motivo diverso dalla prova disponibile. Conservare Parsed immutato, profilo versionato, audit e riapertura se prova scompare. Test su periodo univoco/ambiguo, anni diversi, conflitti, eventi già validi, gap residui, idempotenza e rollback profilo.

### Benchmark D3 su pagine reali

Sei pagine con `low_confidence_date_or_clock` su una timbratura già READY. Il campione è stato estratto in sola lettura dallo Workspace e riscontrato sui PDF originali con hash verificato. Le date, i versi, gli orari e i riquadri sono stati trascritti dalle immagini dei PDF e riprodotti localmente tramite il contratto di osservazione. Ogni caso confronta la riconciliazione OCR di `fbe77d9` con quella di S4 sullo stesso input. Zero inferenze e nessun invio.

| Prova sulle sei pagine | Gap chiusi su `fbe77d9` | Gap chiusi in S4 |
|---|---:|---:|
| Geometria storica senza rotazione documentata, riquadro corretto | 6 | 0 |
| Copia con orientamento verificato sul PDF e riquadro corretto | 6 | 6 |
| Copia con orientamento verificato, senza riquadro | 6 | 0 |
| Copia con orientamento verificato, riquadro spostato | 6 | 0 |

Tutte le 176 timbrature READY mantengono identità, data, ora e verso in ogni prova. Le sei pagine restano `REVIEW_REQUIRED` per altre lacune, con zero pagine selezionate per Delivery. Tempo totale delle 48 riproduzioni locali circa 1,4 secondi, oltre al riscontro visivo. I sei casi storici restano aperti finché la geometria della rispettiva estrazione non è verificabile. Il campione riguarda esclusivamente la corroborazione di orari espliciti già rappresentati.

Su altre 89 pagine reali campionate con un gap di incompatibilità giorno–giorno della settimana, 83 hanno prodotto una traccia diagnostica e nessuna soddisfaceva tutte le condizioni di recupero automatico. I casi positivi di correzione del periodo, la riapertura delle lacune e il rollback di profilo sono riprodotti nella [fixture del calendario](../../tests/test_s4_calendar.py).

## D4 · Query e raggruppamento (S4–S6)

C5: group_by = none, employee, document, lot, employee_document. Filtri prima del raggruppamento, aggregazioni prima della paginazione, ordine stabile con spareggi; identità stabili, gruppo esplicito per dipendente ignoto, nessuna fusione per solo nome. Conteggi filtrati e totali chiaramente distinti, eventi, stati, gap e review. Lista/griglia/navigazione condividono la stessa query e revisione. S4 possiede SQL/API e fixture; S5 selezione e policy AI; S6 UI espandibile/virtualizzata, URL, persistenza e selezione massiva. Selezione gruppo = sole pagine filtrate anche oltre prima pagina, deduplica logica e controllo revisione; nessun cambiamento dello stato via filtro. Test gruppi multi-lotto, omonimi, sconosciuti, filtri combinati, paginazione, cambio vista, selezione obsoleta, parità con review.

## D5 - Parse: lacune semantiche non bloccanti (follow-up S3, P0)

**Problema riprodotto.** `events/extraction/page_analysis.py` incrementa `pages_error` anche per `error_missing_year_month` e `error_day_weekday_mismatch`. `semantic/direct_parse.py::parse_one` considera qualsiasi `pages_error` un errore strutturale e rifiuta l'intero documento; `semantic/parse_checkpoints.py::run_parse` interrompe il lotto al primo errore. Un documento con layout valido, eventi supportati e un periodo incerto non è un documento strutturalmente incompleto.

**Correzione richiesta.** Distinguere il contratto di copertura strutturale (identità, numero di pagine, integrità layout/sorgente, eccezioni reali) dalla validazione semantica. Periodo mancante, giorno incompatibile, direzione o evidenza OCR incerta devono conservare pagina, candidati e motivazioni specifiche; pubblicare gli eventi corretti e aprire i gap pertinenti (REVIEW_REQUIRED/BLOCKED secondo la policy vigente). Non inventare date/direzioni e non rendere operativi candidati non supportati. Una pagina semanticamente incompleta deve essere visibile e revisionabile in Parsed/Explorer e non causare retry o abort del lotto. Conservare analogamente le copertine non riconosciute.

Per errori **veramente strutturali** (input assente/corrotto, layout o identità incompleti, eccezione), mantenere il checkpoint fallito e il motivo diagnostico preciso; proseguire con i documenti indipendenti, senza retry ciechi nello stesso batch. Riportare l'esito parziale e proteggere la pubblicazione atomica: nessun documento fittizio, nessun lotto dichiarato completo se manca una ricevuta, precedente revisione attiva intatta, ripresa dei soli documenti mancanti. Distinguere contatori di pagine in review, documenti strutturalmente falliti e pagine processate. Non aggirare gli invarianti S3 o C5.

**Accettazione:** fixture con documento di più pagine (periodo mancante, mismatch weekday e una pagina corretta) seguito da un documento valido: Parse completa entrambi, pubblica i riferimenti di tutte le pagine e lascia i gap aperti, senza perdere eventi validi o inventarne. Fixture con eccezione strutturale in un documento: i successivi vanno a checkpoint, l'esito è parziale e la revisione precedente resta attiva; risolto l'errore, Resume riusa i documenti conclusi e pubblica una volta sola. Verificare anche la selezione Explorer/review, i log e la ripresa senza OCR. Riprodurre su layout congelati, non sulla run attiva; solo dopo i test riprendere i lotti bloccati. S6 UI/contratto può proseguire su fixture indipendenti, ma D5 precede la verifica operativa di S6 e la review del blocco.

## Ordine e verifica

D1 e D2 possono procedere separatamente dopo migrazioni rispettive; S4 consuma il contratto Parse e integra D3/D4 prima di S5/S6. Non riaprire sessioni già verificate: registrare follow-up e SHA separati. Benchmark locale prima/dopo su campioni reali anonimizzati e fixture sintetiche; conteggi per pagina e motivo, eventi corretti/persi/recuperati, review legittime/inutili, tempo e inferenze. Nessuna consegna o invio AI durante la diagnostica. Aggiornare STATUS con esiti effettivi, non dichiarare implementato sulla base della sola documentazione.

## Esecuzione asincrona

Segui [il piano](PLAN.md#esecuzione-asincrona). Le prove estese sono delegabili su copie isolate. Conserva localmente campione e revisione per confrontare gli stessi input.

| Attività | Prerequisito | Prova delegabile | Lavoro indipendente | Risultato indispensabile |
|---|---|---|---|---|
| D1 | S2 | Confronto delle rotazioni reali | Fixture e verifica coordinate | Isolare la causa prima di cambiare l'algoritmo |
| D2 | Parità S3 | Riparsing selettivo prima/dopo | Test di ancore e durate contabili | Verificare esclusioni e timbrature perse prima di S4 |
| D3 | Contratto Parse D2 | Confronto dei profili offline | Test di ambiguità, riapertura e rollback | Dimostrare le prove di ogni recupero e conservare i casi ambigui |
| D4 | Query S4 per le prove estese | Selezioni multi-lotto su copia | Fixture per omonimi, filtri e paginazione | Validare il contratto SQL prima di S5/S6 e la parità UI e review prima della chiusura integrata |

## D6 - Extract: recupero mirato delle letture OCR (shadow)

Un campione stratificato locale di 36 pagine con PDF verificati ha mostrato
che confidenza bassa e conflitti non provano da soli un errore: 15/20 orari
espliciti iniziali visivamente corretti, 1 errato e 4 dubbi; 5/5 orari di
conflitto visivamente corretti. Degli orari impossibili, 5/6 errati dopo
confronto visivo e retry, uno ancora dubbio. Le date di stampa non sono
necessariamente il periodo del cartellino.

Implementazione shadow: due letture direct-recognition di un ritaglio con
rotazione verificabile (nessuna text detection); selezione e decisione in
`documents/ocr_recovery_policy.py`; checkpoint e report separati in
`documents/ocr_recovery.py`. Standalone `recover_ocr.py`; flag
`run_pipeline.py --steps extract_documents --ocr-recovery`. Non modifica
la fonte Extract o Parsed e non invalida retroattivamente l'OCR compatibile.

Acceptance per la futura applicazione: confronto con ground truth visuale
indipendente per famiglie, falsi positivi, eventi corretti preservati, casi
irrisolti, costo per pagina, recupero di celle prive di token tramite le
strategie regionali esistenti. Se si introduce una nuova revisione Extract,
pubblicarla attraverso il journal canonico e invalidare i soli Parse
interessati; vietato modificare in-place il layout o chiudere gap per sola
confidenza. Nessun identificativo reale nel Git: riferimenti e benchmark
restano locali.

### Esito benchmark shadow

La policy conservativa applicata al pilot su 26 timbrature ha proposto 3/6
correzioni giuste, nessuna proposta errata sui 15 controlli visivi. Su un
secondo campione indipendente di 30 pagine (riferimento trascritto prima delle
inferenze), 29 token ammessi, 14 errori certi, 5/14 proposte giuste, zero
proposte sbagliate sui 13 controlli ammessi e una proposta su un caso dubbio.
Una lettura corretta con un trattino iniziale non e stata candidata dalla
policy conservativa. Totale 8/20 errori certi recuperati, nessuna prova di
sicurezza generale: proposte shadow, non applicazione automatica. Tempi 18,1
e 13,9 secondi per i due replay (inclusi inizializzazione, lettura PDF e
verifica hash), su PC in uso. Nessun identificativo reale nel Git.


## D7 — Recupero presenze da layout e periodo (22/12/2026)

Baseline: 6 lotti pubblicati del Blocco 1, 3.220 pagine in review.
Evidenze locali in `runs/Blocco 1/diagnostics/classification-review-20261222/`:
identificativi raggruppati, 34 verifiche PDF, 340 snapshot unici (layout,
Parsed, eventi, gap, revisione e SHA-256), manifest e confronto shadow.
Nessun PDF, dato personale o snapshot operativo va nel Git.

- **CID**: 106 pagine candidate su Bologna, ratio CID 98–99% nei due
  controlli reali, precedente score 1.0 e nessun OCR. Il fix usa la quota
  di glifi non mappati senza dipendere da `(cid:0)(cid:0)`; impedisce che
  un secondo decoder apparentemente stampabile nasconda il difetto.
  106/106 input congelati superano la soglia; sui due PDF reali il nuovo
  trigger e' `unmapped_pdf_glyphs`, sul controllo nativo valido non scatta.
  OCR shadow su un cartellino: 28 giorni e 85 stringhe-orario, non 85
  timbrature verificate. Recuperare solo pagine afflitte.
- **Timbrature centrate**: 45 pagine Bologna con >=20 righe, zero
  candidati. La banda e' provata dalle intestazioni Giorno, Timbrature,
  Tot. e Orario di lavoro; la prima ora puo precedere l'etichetta
  centrata. 45/45 recuperano evidenze, 2.039 candidati senza direzione
  inventata. Il replay reale S16 recupera 18 candidati e resta in review
  finche' le direzioni non sono dimostrate. La colonna dei totali e
  l'orario teorico non generano candidati.
- **Periodo**: l'espressione regolare greedy per Totali mensili nel mese
  di catturava l'ultima lettera di maggio e la interpretava come ottobre.
  67/67 periodi Mantova sul layout congelato coincidono ora con l'ancora
  esplicita, corroborata dai giorni della settimana. Replay reale S14:
  due orari da zero a due eventi, maggio 2021, COMPLETE.

Test di regressione `tests/test_diagnostic_recovery.py`; `core/parsing.py`
ora incluso nel fingerprint semantico del parser. Dopo il fix: recupero
Extract selettivo su PDF gia verificati con manifest specifico, controllo
integrita degli overlay OCR sulle sole pagine interessate, Parse completo
per il nuovo fingerprint, pubblicazione Workspace e verifica prima/dopo.
Non usare `--only-incomplete-pages` per una modifica semantica globale.


## D8 — Qualità e tracciabilità del parser

Baseline bloccata: 340 snapshot D7 verificati e gruppi di 3.220 pagine in
review su sei lotti, nel dossier locale `runs/Blocco 1/diagnostics/classification-review-20261222`.
Il codice/test Git non contiene documenti reali, identificativi o dati personali.
Ogni sessione parte dalla sola scheda pertinente, da test mirati e dagli
input congelati; nessun avvio pipeline durante sviluppo.

### D8.1 — Righe e orari indipendenti

P0. Estendere evidenze geometriche esistenti: prima giorno e banda della
riga, poi celle e orari, poi direzione/data. Caso Grosseto S21 con colonne
Ent/Usc su intestazioni spezzate: 10 orari osservati ma verso non assegnato.
45 Bologna già riconosciute come candidati dal D7; non forzare l'alternanza.
Prova layout funzionanti, celle mancanti, intestazione separata e orario
contabile fuori banda. Registrare attori, motivi non riconosciuti e confronto
prima/dopo sui casi correlati, senza eventi inventati.

### D8.2 — Periodo con evidenze concordanti

Dopo D8.1: mese/anno stampato, intestazione/ancora esplicita, giorno e
weekday e continuità con pagine adiacenti come evidenze indipendenti.
Preferisci candidato unico corroborato, separa stampa dal periodo e conserva
orari senza data certa con gap, mai inventare un mese. D7 Mantova 67 periodi
corretti costituisce regressione obbligatoria. Test conflitti e controlli.

### D8.3 — Classificazione documentale

Dopo D8.1: 785 riepiloghi contabili, 284 moduli amministrativi, 452 cedolini
candidati (insiemi disgiunti), 42 EMPTY_VALID candidati. Criteri positivi
per famiglie, mai zero eventi = NON_ATTENDANCE. Verificare assenza di
timbrature con geometria di banda, contenuto visivo e controlli positivi
di cartellino con stesso header. Conservare casi incerti in review.

### D8.4 — Qualità regionale Extract

Dopo la conclusione OCR e D8.1. Segnalare celle visibilmente occupate
ma non lette, anche con mediana OCR alta; distinguere durata e timbratura,
usare regioni/linee esistenti e retry limitati. Shadow con ground truth
visiva, niente modifiche automatiche senza evidenza, nessun refresh
operativo durante test.

### D8.5 - Suffissi orari e copertura celle timbratura (22/12/2026)

P0. Nel replay post-D8 di Pisa AOUP/AUSL 2026 due ritagli PDF verificati
mostrano `07:06 o` e `06:57 o`; il layout acquisito contiene `07:060` e
`06:570`. Le colonne E/U sono osservate, ma i token non diventano candidati.
La query diagnostica trova 553 pagine candidate con almeno un valore di
questo formato assente dagli orari Parsed; 472 presentano almeno due righe,
307 sono documentalmente COMPLETE. Non assumere che tutti i 4.750 valori
potenziali siano timbrature reali. Evidenze locali in
`diagnostics/classification-review-20261222/pisa-suffix-clock-*.json`.

- Riconoscere il suffisso soltanto nella cella E/U osservata, con riga
  giornaliera valida; conservare testo originale, coordinate e motivazione.
- Non ripulire globalmente gli orari, non promuovere durate o importi,
  non inventare data o direzione. La copertura delle celle con orari
  riconoscibili deve produrre evento o gap motivato, mai perdita silenziosa.
- Replay isolato sugli stessi layout, confronto eventi prima/dopo,
  controlli negativi per durate, importi e colonne non osservate; verificare
  almeno i due token PDF, parita degli eventi gia corretti e nessun OCR nuovo.
- Parse fermato dal committente: 11/13 lotti pubblicati, Ragusa 2025 al 51%.
  Riprendere dopo verifica dei test e decisione operativa.

Esito replay isolato: 553/553 pagine, 3.520 -> 10.206 eventi parser candidati
(+6.686 su 466 pagine), nessuno precedente rimosso; 25 candidati non emessi
restano gap in review. I due campioni PDF sono recuperati a livello di candidato.
31 test strutturali ed evidenza passati. Nessun aggiornamento OCR ne artefatto
operativo; periodo e timbrature datate da validare nel parsing completo.
Report locale pisa-suffix-clock-replay-final.json.

### D9 - Compatibilita e invalidazione selettiva parser

Obiettivo: separare identita del codice e compatibilita semantica dei risultati.
Oggi il nuovo fingerprint del parser invalida globalmente i checkpoint; una
patch locale come D8.5 non deve ripetere decine di migliaia di pagine estranee.

- Una patch dichiara fingerprint sorgente/destinazione esatti, ambito e
  selettore deterministico sul layout congelato (non sulla sola review).
  Ripetere tutti i casi potenzialmente cambiati, incluso COMPLETE; mai
  limitarsi ai casi noti degli agenti. Selettore versionato e spiegabile.
- Fallback conservativo: regola non conosciuta, catena incompleta, modifica
  globale, calendario/config o input incompatibile, inventario non verificato
  richiedono ricalcolo; nessun riuso per fingerprint asseriti ma non verificati.
- Con la semantica attuale il periodo puo dipendere dal documento: chiudere
  il perimetro sulle dipendenze documentali, senza forzare replay della sola
  pagina se il contesto potrebbe cambiare. Separare esplicitamente le future
  regole page-local da quelle document-level e globali.
- Preservare le ricevute valide e la provenienza parser originale (non
  riscrivere il risultato come prodotto dalla versione corrente); registrare
  il motivo di compatibilita con la patch, input e revisione verificati.
  Pubblicare atomico e ricomporre solo documenti realmente interessati.
- Accettazione: patch D8.5 da fingerprint precedente, target su token orari
  potenziali anche in pagine COMPLETE, pagine di controllo immutate, aggiunta
  modifica/rimozione input, cambio config, versione sconosciuta, interruzione
  e resume idempotente, parita eventi/gap e proiezioni. Dry-run con lista e
  conteggi dei target; fixture isolate e nessuna nuova OCR.
- Sviluppo mentre Parse post-D8.5 e in corso: non cambiare in modo dinamico
  il digest o il runtime della run attiva; integrare/testare in isolamento.

#### Uso operativo del MVP

1. Prima della modifica registra `py src\scripts\parser_compatibility.py --describe-current`
   e ripeti dopo la modifica (stesso parametro `--max-unmatched-examples-per-file`
   del lotto). Confronta il `parser_fingerprint` esatto, non lo SHA Git.
2. Registra nel config del blocco (`steps.extract_events.parser_patches`) una
   lista di dichiarazioni. Esempio schematico, non attivo:

```json
{
  "schema": "nursind.parser_patch.v1",
  "id": "D8.5",
  "from": "<fingerprint esatto precedente>",
  "to": "<fingerprint esatto successivo>",
  "selector": "d8.5_card_marker_zero.v1",
  "scope": "page"
}
```

   Il selettore appartiene al catalogo verificato in `parser_compatibility.py`.
   Non riutilizzare un selettore per modifiche semantiche diverse. Usare
   `scope: document` se il contesto condiviso cambia; senza dichiarazione
   applicabile il comportamento resta full. Anche pagine incomplete o con
   geometria incerta vengono ricalcolate in via conservativa.
3. `py src\scripts\parser_compatibility.py <bundle.json>` fornisce dry-run
   in sola lettura su un documento serializzato (prior/current/manifest,
   doc, payload, row, input_dir e patch); espone target, riusi e motivi.
   La preview aggregata direttamente sul blocco e la catena multi-patch
   rimangono follow-up; origine mista non verificabile ricade in full.
4. Il normale `py src\scripts\run_pipeline.py --run "runs/Blocco 1" --resume --steps parse_documents`
   applica automaticamente la dichiarazione esatta. Receipt e digest sono
   verificati, manifest espone `parser_compatibility`, pagine conservano
   `parser_run` originale. Il nuovo fingerprint e la compatibilita di una
   pagina non implicano che questa sia stata rielaborata.

Esito MVP: 4 test del planner + 2 fixture end-to-end passati; nella fixture
mista un documento compatibile e una pagina compatibile restano identici,
una sola pagina COMPLETE target viene riparsata, secondo resume zero analisi.
Testate interruzioni sintetiche prima/dopo promozione SQLite, con recupero
senza ripetere i documenti confermati; nessuna prova operativa su Blocco 1.
Il digest del parser attivo e rimasto invariato; la modifica al coordinatore
si applica a nuove esecuzioni, senza interrompere la run D8.5 in corso.

### D10 - Formati orari compatti e frammentati

Punto di partenza: Bologna p3, nuova revisione D8.5 pubblicata 22/12/2026.
`07:050` -> `07:05` U e un evento Parsed confermato; `06550` a confidenza
98,6 rimane non interpretato. La stessa pagina e documentalmente COMPLETE,
ma contiene avvisi OCR. P9 mostra conflitti di lettura nonostante confidence
alta: non abbassare indiscriminatamente la soglia. Tenere separati recupero
formato, letture discordanti e qualita OCR.

Censire su allineamenti/layout congelati di tutti i lotti anche COMPLETE.
Verificare PDF originali tramite digest; riconoscere `HHMM0` (o stampata)
soltanto nella cella E/U osservata con riga giornaliera valida. Per frammenti
richiedere ricostruzione geometricamente univoca, altrimenti gap specifico
con bbox e testo originale. Non promuovere conti, durate, placeholder o
zeri isolati; conservare timbrature reali di mezzanotte. Test negativi,
replay a parita di input, nessun evento precedente rimosso; D9 selettore
conservativo su tutti gli input potenzialmente modificabili. Costruire e
verificare fuori dalla run attiva; applicare dopo autorizzazione operativa.

23/12/2026: baseline D8.5 pubblicata integralmente, 47.740 pagine, 3.350
UNRECOGNIZED, 6.464 REVIEW_REQUIRED, 1.221.464 eventi Parsed. Patch D10
applicata con digest sorgente esatto, 29 test (motori, selettore e runtime
compatibilita) superati. Dichiarazione D9 verificata contro i manifest
pubblicati dei 13 lotti; prova planner su input reali: tre documenti
Bologna riusabili integralmente, documento Bologna p3 selezionato,
FTGM 2024 parziale (13 pagine riusate, 111 target). Nessuna nuova
inferenza OCR; gli eventuali eventi recuperati vanno misurati dopo
pubblicazione. I 2.933 match raw non equivalgono a timbrature valide.
