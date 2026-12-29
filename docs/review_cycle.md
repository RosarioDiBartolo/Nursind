# Campionamento e verifica delle pagine da rivedere

Il ciclo legge lo [stato canonico di Explorer](workspace_page_state.md) sul layer Effective.
Usa un’unica transazione SQLite in sola lettura. Non avvia OCR, servizi AI o processi di
pubblicazione. Ogni esecuzione scrive un nuovo report locale. I report contengono
identificativi e restano nella directory diagnostica esclusa da Git.

## Un giro completo

Dalla radice del progetto, scegliere una directory di lavoro nuova e indicare l’archivio
locale delle letture. La directory dell’archivio contiene il manifest e il registro delle
esclusioni. Per prove sintetiche senza archivio si può omettere `--medium`.

```powershell
$python = ".\.venv\Scripts\python.exe"
$out = "runs/diagnostics/review-cycle-" + (Get-Date -Format yyyyMMdd-HHmmss)
$archive = "runs/diagnostics/ocr-v6-medium-20261228"
& $python src/scripts/review_cycle.py --medium $archive --per-document 2 --output "$out/sample-01.json"
```

1. Controllare `summary`, la revisione e le voci con `sample=true`. La priorità è il numero
   crescente di pagine fisiche residue del lotto. Per ogni documento si parte dalla famiglia
   più frequente e si cerca una seconda pagina diversa, anche per posizione nel documento.
   Le famiglie usano causa, rotazione e fasce orizzontali con orari firmati su più righe.
   Sono indizi per il campionamento. Non dimostrano l’esistenza di una tabella.
2. Identificare i casi sugli originali in `runs/sources/<sha>.pdf` alla pagina fisica
   `page` (da 1). Consultare anche i token della lettura indicata. I riferimenti logici
   sono pseudonimizzati. Le pagine protette e quelle riservate in archivio partecipano
   solo tramite i metadati dello stato. Verificare anche i casi contrari su altri PDF.
3. Correggere una causa per volta nel modulo che la produce. Aggiungere prove positive,
   negative e di invarianza degli eventi preesistenti. Confrontare le regole sulle stesse
   evidenze nella funzione `review_cycle.shadow.compare`. Il comando esegue il confronto
   implementato lì. Una nuova regola del parser richiede il relativo confronto isolato.
4. Rieseguire il confronto e campionare poi gli esempi ancora inesplorati.

```powershell
& $python src/scripts/review_cycle.py --medium $archive --previous "$out/sample-01.json" --replay --output "$out/replay-01.json"
& $python src/scripts/review_cycle.py --medium $archive --previous "$out/replay-01.json" --output "$out/sample-02.json"
```

`--previous` controlla impronta e Workspace. La chiave fisica è la coppia SHA-256 del PDF
e numero pagina. Il replay scarta le pagine uscite dalla coda e rinvia al campionamento
quelle nuove o cambiate. Gli alias con più contesti rimangono separati per la riconciliazione.
Un’altra esecuzione di replay con lo stesso report precedente di tipo replay e regole
invariate riusa i confronti verificati. `seen` indica una selezione nel campione a parità
di evidenza. Non rappresenta una revisione completata. Interrompere il ciclo quando si
esauriscono i casi nuovi, oppure quando non emergono altri riscontri verificabili. Un
guadagno solo sui casi di sviluppo non basta per estendere la regola.

## Come leggere i risultati

- `summary.references`, `physical` e `documents` hanno denominatori distinti.
  `previous_ref_states` conta le destinazioni dei riferimenti del ciclo precedente.
  Una scomparsa o un cambio di identità rimane separato da READY. `entered_review_refs`
  conta gli ingressi nella selezione, inclusi i nuovi documenti.
- `delivery` conta i riferimenti per obbligo effettivo. `diagnostic` conta i riferimenti
  con ciascun residuo diagnostico e può avere sovrapposizioni. `selected_not_open`
  segnala gli ID selezionati assenti dall’insieme aperto per ulteriore verifica.
  `review_pending` può dipendere dallo stato funzionale senza ID specifici.
- `shadow` separa gli esempi già campionati da quelli rimanenti. Il primo confronto riguarda
  solo gap OCR di bassa confidenza collegati a un singolo evento valido già presente.
  `baseline` richiede un orario E/U esplicito, sovrapposizione IoU almeno 0,60 e lettura
  Medium con confidenza almeno 90. `strict_box` ammette anche un singolo codice numerico
  delimitato. `candidate` ammette inoltre rettangoli con centri reciprocamente interni,
  IoU almeno 0,40 e intersezione almeno pari al 90% del rettangolo minore.
  Le letture devono concordare con l’evento su orario e verso. Si escludono mezzanotte,
  ambiguità di posizione e riuso dello stesso token. Nessun indice passa tra layout.
- `hypothetical_clear` simula la copertura di quei soli gap, conservando tutti gli altri.
  `projected_coverage_unknown` segnala che anche dopo questa ipotesi manca la prova
  richiesta dallo stato canonico. Le concordanze OCR non certificano la data, la
  completezza della pagina o l’idoneità alla pubblicazione.
- `--labels file.json` durante il replay confronta le ipotesi con verifiche visive locali.
  Il file ha `schema=nursind.clock_labels.v1` e una lista `labels`. Ogni elemento riporta
  `sha`, `page`, `input` del report, `gap`, `event` e `verdict` tra `match`, `conflict`
  e `unknown`. Includere anche i casi non rilevati. La precisione e il richiamo sono limitati
  alle celle etichettate e valutabili. Le etichette non costituiscono ricevute operative.
- INFO e diagnostica vanno su stderr. L’output predefinito e con `--verbose` è sintetico.
  Usare `--json` per il report completo su stdout. Verificare `status=success` e codice 0.
  Un errore di lettura locale produce `partial` e codice 1, con gli errori nel report.
  Un input non valido interrompe il comando. Un annullamento restituisce 130.
