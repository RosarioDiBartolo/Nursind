# Copertura storica attestabile: prova per pagina, non certificazione generale

## Perché il censimento strict aveva zero READY

Il censimento rev3505 non riceveva un manifest di receipt approvate per la copertura; la sola selezione delivery_gap=false non è prova indipendente. La verifica manuale indicizzata di 8 classificazioni già sigillate in manual-current-proof.json ha trovato 8 NON_ATTENDANCE attive, tutte con evidence_identity esatto e zero eventi: sono esclusioni corrette, non COMPLETE. Altre 8+8 righe attive dai due lotti noti erano NON_ATTENDANCE. Non è un censimento globale. La rotazione None nelle otto impedisce il binding del vecchio adapter visuale, ma non invalida la decisione documentale esatta. Un vero COMPLETE/EMPTY_VALID manuale richiede decisione attiva e sorgente/evidenza correnti, non semplice flag manual_reviewed.

## Gold indipendente storico: copertura semantica per pagina

Sulle 479 annotazioni già sigillate (399+80), a revisione3505, il confronto stretto delle occorrenze reali data/ora/direzione con il baseline Effective dà 351 complete-readable esatte e senza unresolved, 53 nonattendance esatte, 61 mismatch/extra marker e 14 parziali o ignote. L'ulteriore requisito di tuple uniche e bbox originale presente, valido, distinto lascia 347 candidate semantiche (4 HOLD per bbox mancanti). Esempi storici esposti, non nuovo holdout o stima globale.

Il confronto indicizzato di tutte e 347, sul solo snapshot rev3505, ha ricalcolato il binding congelato source/layout/source_digest_set/ready_projection_digest/entity inventory, verificato la proiezione corrente e gli obblighi. **341/347 attestabili secondo il criterio semantico proposto**, 11.182 eventi validi già presenti; 6 HOLD (5 con obblighi operativi contrari, 1 EXCLUDED preservata), nessuna nuova timbratura, nessuna promozione.
- Blocco1 127 (102 funzionale READY +25 funzionale REVIEW_REQUIRED); Blocco2 214 (189 +25). Tutte senza delivery gap; 335 con rotazione layout None, 6 con rotazione esplicita.
- Una tuple univoca data/ora/direzione, osservata nella sorgente PDF intera leggibile e posizionata nella sua annotazione originale, identifica semanticamente un'occorrenza finale senza richiedere a priori il binding geometrico del layout. Non certifica la posizione dell'anchor, non consente crop/nuovo OCR, non converte None in 0. Se tuple duplicate, bbox ambigua, sorgente/stadio incoerenti o prova contraria fisica, serve risoluzione esplicita o HOLD.
- Nei 6 casi a rotazione esplicita positivi, astra-0019 19/19 e astra-0043 44/44 ancoraggi IoU>=.5; astra-0050 29/37 con anchor, 25 IoU>=.5, 4 sovrapposizioni >=.4141, nessuno zero overlap. Non completa prova spaziale, ma nessuna contraddizione semantica univoca. Tre vere pagine leggibili senza timbrature (0028/0049/0054) sono candidate semantiche positive: zero eventi verificati è diverso da zero eventi estratti. Un originale con 26 bbox gold mancanti resta HOLD prova di copertura indipendente e conserva CLOSED_WITH_LIMITATIONS.
- Record proposal-only historical_semantic_attested, non globale certificazione del detector; per promozione serve decisione esplicita sulla base di copertura e manifest approvato. Il ledger non è approvazione autoprodotta.

Artefatto runs/diagnostics/unified-closure-20261227/historical-coverage-proposals/semantic-gold-pk-validation.json, SHA256 6a1d8b87aa793a82b99da81e2c374ee35035ee89e22c9a8008bef60d7b20b2ea, checksum c2f42ca04310765114ad8823f98ce17e8adfe8ce53bed195aa8118f4ce416357. Script validate-semantic-gold.py ripetibile, output esclusivo; no PDF/OCR/review. Il packet metadata semantic-gold-candidates.json conserva le 347 candidate. I 256 gold M5 sono rev966 (252 complete incluse 28 nonattendance, 4 parziali); soltanto 67 (14 pilot +53 confirmatory) passano il prerequisito metadata tuple uniche+bbox, 157 mancano bbox, 28 nonattendance, 4 parziali. Nessun ribinding 966→3505 implicito, nessuna promozione; M5 non ha superato acceptance del validatore.

## AI review già riuscita: possibilità e limiti

Il contratto period-position-v1/category richiede di leggere tutte e sole le timbrature nel PDF, direzione esplicita, period/day, bbox originale. Ma il prompt dice anche di non creare orari illeggibili, e il formato storico non impone un flag esplicito di pagina interamente leggibile; status=ok attesta la risposta valida, non la completezza visiva. I due run batch originali runs/openai-benchmark-local/... configurati nel notebook non sono presenti sul repository corrente. I record Workspace conservano fonte/run, source_digest/page_ref/revision, status, osservazioni originali e metadata, ma né il piano/receipt sorgente originario né un hash esplicito del prompt completo verificato nel record. Non recuperare nuove risposte né invocare API.

Probe limitato di 12 AI attive dal frozen snapshot:
- 4 Ragusa 2025: source+parser revision correnti, review ok, 44+44+44+38=170 occorrenze esattamente riconciliate uno-a-uno, zero inferred/override/not_recovered/operational gap. Adapter verifica tuple e entity/observation IDs, original_events normalizzati e provenienza corrente, poi HOLD full_page_batch_scope_receipt_missing.
- 4 La Spezia: 1 nonattendance, 3 letture vuote non dimostrano copertura attendance (nessuna promozione); 4 Catanzaro: sorgente uguale ma revision vecchia, HOLD historical_review_rebind_required.
- Il helper historical_review_coverage.py richiede ricevuta originaria whole_source_page approvata (hash assignment/response, contratto, run, page/ref/source/revision, hash reading), stato coerente, nessuna osservazione mancante o direzione/data inferita, nessun override ambiguo, una decisione univoca per observation_id e ID evento finale con tuple identiche, nessun extra, nessun obbligo contrario. Rifiuta tuple duplicate senza posizioni distinte. Se manca marker di leggibilità completa, review_readability_unproven HOLD; la riconciliazione rimane utile, non auto-promozione. Una futura policy AI accepted review, se l'utente la approva e l'attestazione esatta è disponibile, è distinta da verifica indipendente; nessuna auto-riapertura di pagine già esposte. Non usare status=ok o observed=represented da soli.

## Regole positive generalizzabili: confronto diagnostico fallito

Confronto storico metadata-only, su 479 pagine Astra rev3505 e 256 M5 rev966 con etichette già esposte. Regole fissate prima del punteggio; precisione = vere READY / selezionate con verità nota; falsi READY includono eventuali nonattendance (da EXCLUDED) e mismatch reali. Marker stampati non sono timbrature reali; le parziali con omissioni certe sono difettose, altrimenti unknown. Niente nuove immagini/OCR/review. Per Astra sono stati letti soltanto i 479 PK del campione (source/layout/entity digest verificati). Per M5 solo predizioni/shadow e gold storici, non rebinding o lettura Workspace rev966.

| Astra (479) | Selezionate | Vere READY | False READY | Unknown | Precisione nota |
|---|---:|---:|---:|---:|---:|
| Legacy funzionale READY | 332 | 294 | 37 | 1 | 88,8% |
| Profilo senza obblighi | 422 | 344 | 72 (23 documentary) | 6 | 82,7% |
| + supporto righe/date mese intero | 350 | 304 | 40 | 6 | 88,4% |
| + token OCR E/U espliciti in biezione | 63 | 51 | 12 | 0 | 81,0% |
| + token OCR in lane supportate in biezione | 21 | 17 | 4 | 0 | 81,0% |

Il supporto righe/days e la biezione con token già estratti possono mancare tutte le occorrenze che l'OCR non ha riconosciuto; sono utili per diagnosi, non sufficienti per READY. Un anchor grafico mancante non blocca un valore semanticamente provato; soltanto rende inapplicabile la regola geometrica, senza trasformarla in uno stato bloccato.

| M5 (256) | Selezionate | Vere READY | False READY | Unknown | Precisione nota |
|---|---:|---:|---:|---:|---:|
| Legacy READY | 192 | 166 | 25 | 1 | 86,9% |
| Non-suspect | 108 | 100 | 8 | 0 | 92,6% |
| Righe/giorni supportati + clock anchors | 13 | 8 | 5 | 0 | 61,5% |
| Strict zero uncertain / supported exhaustive | 0 | 0 | 0 | 0 | non stimabile |

M5 shadow scope=partial su tutte le 256 e non ha prodotto SUPPORTED exhaustive. Non equiparare INDETERMINATE a copertura positiva. L'artefatto include raggruppamenti per blocco, arm, subset, layout family, conteggi cluster fonte (una pagina per source nei campioni); correlazione familiare resta, nessun risultato è prospective holdout. Nessun criterio generalizzabile validato: non usare una nuova scorciatoia per dichiarare READY senza prova. Calibrare un nuovo validatore indipendente su sample prospettico e disgiunto, misurando falsa READY e copertura/astensione per famiglia, con soglia di accettazione predefinita. Intanto riutilizzare positivi storici puntuali solo con accettazione della policy.

Report runs/diagnostics/unified-closure-20261227/historical-coverage-proposals/positive-coverage-rule-diagnostics.json, SHA256 4bf48fa49c7a436810fc23216f7825b0e4e60f58339880cd7ab8abefeca6af58; rule helper coverage_positive_rule_probe.py, script compare-positive-rules.py. Grosseto 2015 p1 non corrisponde a un record esatto in questo subset 479: non grandfather. Le cinque pagine con 89 recuperi verificati restano parzialmente corrette, non nuove prove di completezza (test sintetico).

## Contratto di stato e scelta utente

- Prova positiva piena compatibile ma in formato storico: adattare e verificare esatta identità, non imporre per forza una nuova revisione o un binding spaziale irrilevante alla semantica.
- Vero unresolved/contraddizione: REVIEW_REQUIRED con obbligo concreto; CLI di Review e filtro Explorer nello stesso scope/revisione devono usare lo stesso operational_queue_eligible assieme al filtro REVIEW_REQUIRED.
- Prova mancante/stale/parziale: REVIEW_REQUIRED / coverage_unknown; non avvia automaticamente recovery/AI/manuale. Se pregresso esposto, solo diagnostica, mai riapertura. Esclusioni e limitazioni accettate restano distinte.
- Le timbrature valide restano intatte; la scelta utente riguarda il livello di sufficienza dell'evidenza, non cancellazione o soppressione del corpus valido. Non applicare una policy finché non è stata scelta e verificata.

Tutto proposal-only, nessuna modifica al Workspace, ai produttori o alle revisioni pregresse.
