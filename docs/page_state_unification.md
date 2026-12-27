# Stato unico della pagina: contratto e migrazione shadow

## Problema

Oggi la composizione semantica deriva lo stato funzionale da tutte le evidenze pertinenti, mentre page_selection valuta obblighi di consegna più stretti. La proiezione Effective conserva state, delivery_gap, delivery_counts, operational_issues e residual_gaps; delivery_state.py interpreta questa selezione e risponde all'API con un altro enum. Il caso REVIEW_REQUIRED funzionale + READY di consegna non è necessariamente un errore: può avere soltanto diagnostica residua. Il campo ready della tabella explorer_projection e events nel payload contano **timbrature**, non pagine pronte.

## Contratto unico (cinque valori)

La proposta eseguibile è core.workspace.page_status_shadow.derive_page_status. Precedenza:

1. BLOCKED: errore tecnico o sorgente incoerente esplicitamente provati; non semplicemente mancata elaborazione.
2. REVIEW_REQUIRED: selezione operativa positiva, oppure valutazione mancante/incoerente o copertura non determinata. Il motivo distinguerà OCR, parsing, verifica umana o verifica di copertura; non costituisce un'autorizzazione ad agire.
3. EXCLUDED: esclusione documentale provata, senza obblighi operativi contrari.
4. CLOSED_WITH_LIMITATIONS: limitazioni esplicitamente accettate, senza obblighi contrari.
5. READY: selezione operativa valutata negativa e copertura sufficiente; eventuale diagnostica residua non diventa un secondo stato.

Nessun NOT_EVALUATED come stato: assenza di valutazione diventa REVIEW_REQUIRED / coverage_unknown; lo stadio non ancora elaborato resta metadato. Non concludere READY a partire dall'assenza di eventi o di segnalazioni, né da una revisione registrata. Correzioni/recuperi/revisione/chiusura gap su pagine già revisionate AI o manualmente restano fuori ambito operativo; lo storico è un vincolo ortogonale, solo diagnostico, non esito positivo e non cambia automaticamente lo stato.

Durante la transizione, un esplicito delivery_gap=false Effective e lo stato funzionale READY o REVIEW_REQUIRED danno soltanto readiness secondo il **profilo** (coverage_basis=profile_only). Il modello shadow accetta separatamente coverage_assessment=confirmed/unknown: unknown veto READY; confirmed richiede evidenza indipendente esattamente vincolata a sorgente/layout/proiezione. In particolare il badge Consegnabile attuale rimane conforme alla selezione API, non una certificazione di completezza visiva. Senza evidenza indipendente sufficiente il contratto finale non può certificare READY: il censimento strict sotto quantifica l'ipotesi conservativa. EXCLUDED e CLOSED_WITH_LIMITATIONS restano distinte da copertura ignota generica perché esiste una decisione documentale specifica.

## UI transitoria e migrazione necessaria

Lista, griglia e Inspector condividono il modello pageStatusModel e un solo badge DeliveryState. I dettagli espongono motivi, conteggi di obblighi per tipo, evidenze residue, timbrature valide, storico revisione (neutro). Non sommare conteggi eterogenei. L'API attuale filtra solamente per singolo delivery_state legacy: NEEDS_REVIEW e NOT_EVALUATED sono pertanto due sottocasi di compatibilità esplicita, **non** due stati e non una falsa unione. La coda legacy QUEUE è una vista, non uno stato. La vecchia selezione funzionale non compare come filtro primario Effective.

Migrazione coordinata dopo audit:
- Definire produttore di coverage_assessment vincolato a digest sorgente, layout, chiave di composizione/proiezione e assessment policy; usare soltanto prove ancora valide. Assenza di prova sufficiente: unknown; non più fallback profile_only quando si richiede stato canonico finale.
- Calcolare il contratto unico in proiezione per pagina/stadio, conservando motivi e conteggi separati; adottare un campo canonico indicizzato o un predicato SQL generato dal medesimo contratto con test d'equivalenza. Nessuna riscrittura delle evidenze o delle sorgenti.
- API list/detail/group/facets e query di selezione devono fornirlo in modo coerente; la UI consuma lo stato canonico, non ne ricalcola uno divergente. Un filtro REVIEW_REQUIRED copre la vera unione di tutti i motivi; i vecchi URL NEEDS_REVIEW/NOT_EVALUATED possono essere tradotti in stato + motivo, senza moltiplicare il totale pagine. Eliminare il vecchio filtro funzionale come stato operativo; se necessario lasciarlo nei soli dettagli diagnostici.
- Audit dei conteggi pagine e transizioni per ogni blocco, confronto con profili/strategie attivi e con esempi noti; nessun READY da assenza di evidenze, nessun edit operativo su storico protetto. Confrontare list/grid/group/inspector/facet sul medesimo insieme di ref canonici, e verificare invarianti su timbrature, sorgenti e revisioni. Attivazione solo in seguito, dopo la verifica delle differenze; non applicata in questo intervento.

## Censimento ripetibile, non eseguito sul live

Terminati visual writer, obligations e altre I/O pesanti, fissare la revisione Workspace esatta e una nuova destinazione di diagnostica. Dal repository (PowerShell):

    $env:PYTHONPATH='src'; .venv\Scripts\python.exe -m scripts.audit_page_status_shadow --workspace runs/.workspace.sqlite --revision REVISIONE_INTERA --out runs/diagnostics/page-status-shadow-REVISIONE_INTERA.json

L'audit apre una sola connessione SQLite mode=ro/query_only, una sola scansione streaming delle proiezioni Effective dei due blocchi, con snapshot transazionale e schema/revisione fail-closed. Nessun OCR/API/review, nessuna lettura di journal, sources o documenti, nessuna scrittura Workspace. Le transizioni sono aggregate per blocco, scenario, vecchio funzionale/consegna, nuovo stato, motivo, qualità di prova e revisione storica; per categoria un solo esempio con hash non contenente dati di dipendente, documento o ref. Non sovrascrive un receipt.

Lo scenario compatibility misura le differenze del contratto transitorio. Lo scenario strict_no_independent_evidence rappresenta il limite conservativo senza join di coverage evidence: ogni READY potenziale diventa REVIEW_REQUIRED / coverage_unknown, mentre specifiche esclusioni/limitazioni e blocchi restano separati. Non è una misura della copertura visiva effettiva. Per il censimento definitivo aggiungere la join alle attestazioni di coverage già sigillate, validandone ogni identità e senza rileggere/revisionare pagine. Una sola riga per pagina Effective; analizzare stage differenti separatamente per non duplicare i ref.

I 710 candidati già verificati dal coordinatore sono tutti Effective REVIEW_REQUIRED con delivery_gap=true; nessuna pagina READY in quel sottoinsieme. Non costituiscono un censimento dei due blocchi. Questo intervento non esegue la scansione live e non modifica il produttore operativo.
