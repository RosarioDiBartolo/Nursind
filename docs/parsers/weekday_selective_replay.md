# Replay selettivo dei calendari con soli weekday

`replay_weekday_calendars.py` cerca letture che diventano riconoscibili con la
prova aggiornata della colonna Giorno. Non pubblica Parsed/Effective e non
dispone di modalità apply. Workspace e censimento vengono aperti in sola
lettura; gli output risiedono sotto `runs/diagnostics/`.

Riutilizza il journal del discovery con associazioni esatte lotto/SHA/pagina,
verificandone il legame al censimento. Il perimetro noto comprende 11.696
scansioni; le 105 `no_text_no_image` restano HOLD. Le pagine native, le origini
non dimostrate e le estensioni CID non entrano nella selezione. Per ciascun
documento legge l'estrazione esistente e le ricevute Medium disponibili,
verificando sigilli e identità fisica. Non esegue OCR o rendering.

Il controllo geometrico precede il parsing: il replay riguarda solo letture
con calendario completo provato dalla nuova regola e non dalla precedente.
Il confronto usa lo stesso parser corrente e lo stesso layout congelato,
sostituendo soltanto la funzione storica di prova del calendario. La versione
Git e il digest della funzione precedente sono registrati nel report: non è
un confronto fra due interi rilasci diversi del parser.

Le revisioni AI/manuali, comprese quelle inattive e quelle presenti sugli
alias fisici, rendono il risultato diagnostico/HOLD. Storia sconosciuta,
detached non risolte, binding cambiato e fonti già integrate restano HOLD.
La non intersezione storica consente solo una proposta, mai ammissione
automatica. Ogni candidato conserva il digest del dettaglio Effective
corrente e una differenza separata rispetto a tale baseline; Effective non
viene ricomposto, sostituito o ripubblicato. Le 178 integrazioni operative non
sono un input da riscrivere.
Il multiset del confronto Effective usa gli eventi READY, come il comparatore
Workspace esistente; non certifica l'assenza di altre entità o lacune.

## Comando riprendibile

Dalla radice del repository, con un solo processo:

```powershell
.venv\Scripts\python.exe src/scripts/replay_weekday_calendars.py --workspace runs/.workspace.sqlite --journal runs/diagnostics/attendance-discovery/3541/9e9e50c640ade54f74d356effba18be2d8f920eb2907c21f4d66a8c21a7098ce/journal.sqlite --census benchmarks/ocr-study-20261228/census.csv --archive runs/diagnostics/ocr-v6-medium-20261228 --output runs/diagnostics/attendance-preview/weekday-selective-replay
```

`--limit N` limita i documenti nuovi da elaborare; ripetere il comando senza
limite riprende quelli pendenti. `--previous-ref` seleziona il commit della
regola storica (default `23e25c2^`, risolto a SHA completo e sigillato nel
report). Eseguire esclusivamente codice di repository attendibile.

Il journal è vincolato alla revisione Workspace, al parser, al codice del job,
al censimento e al manifest Medium. Se questi cambiano serve una nuova
cartella output: la vecchia cache non viene attribuita alla nuova policy.
Le modifiche agli input di un documento invalidano quel checkpoint; gli
artefatti candidati vengono verificati prima del riuso. Le letture già
completate rimangono distinguibili dalle nuove elaborazioni.

Output:

- `summary.json`: stato, revisione, perimetro, conteggi, candidati e problemi;
- `journal.sqlite`: checkpoint per documento;
- `inputs/*.json`: layout dei soli candidati, congelati con identità;
- `candidates/*.json`: prova calendario, protezioni, eventi prima/dopo,
  multiset delle aggiunte/rimozioni e possibili differenze di data/verso.

Letture diverse della stessa pagina sono alternative, non eventi da sommare.
`rule_added`/`rule_removed` contano le differenze per lettura. Non sono il delta
di un export operativo. Anche un confronto senza perdite richiede verifica
documentale e controlli correnti prima di un'eventuale ammissione separata.

Exit 0 significa scansione completata senza errori o documenti pendenti;
exit 2 indica risultato parziale; exit 1 indica errore del comando. COMPLETE
non significa copertura documentale completa o autorizzazione operativa.
INFO e heartbeat ogni 15 secondi vanno su stderr; stdout normale/verbose
rimane conciso. `--json` restituisce esplicitamente il report strutturato.

I test verificano immutabilità del database, protezione delle revisioni e
degli alias, scope nativo/HOLD, ripresa, invalidazione degli artefatti,
revisione concorrente, avanzamento durante attese, fallimenti parziali e
modalità normale/verbose/JSON. Non sono eseguiti push, deploy o nuovi writer
operativi dal comando.

## Esito della prima scansione completa

Snapshot Workspace **3551**, 575/575 documenti, 11.696 scansioni, 105 pagine
senza testo/immagini in HOLD. Controllate **14.143 letture** (11.696 estrazioni
esistenti e 2.447 Medium); eseguiti soltanto **9 replay**, in circa **126 secondi**.
Nessun errore o documento pendente. Nessuna pagina nativa inclusa.

| Famiglia | Pagine candidate | Esito |
|---|---|---|
| Pisa AOUP 2024 | 15, 16, 17, 20, 21, 24, 25 | 7 protette AI/manuali o da fonti esistenti: solo diagnostica |
| Pisa AUSL 2026 | 107 in due documenti distinti | 2 proposte non protette, entrambe ancora HOLD per verifica indipendente |

Sono 8 candidate ulteriori rispetto alla p24 già conosciuta. Per le due p107
il parser passa da 1 a 35 eventi. L'occorrenza precedente delle 08:07 E viene
associata dal 1 al 22 ottobre 2025: la differenza rimane esplicita, senza
cancellare nulla. Effective READY contiene zero eventi su entrambe nello
snapshot. I PDF hanno SHA diversi ma i layout OCR sono identici: **non sommare
le due pagine come 70 nuove timbrature uniche** senza verifica dei duplicati.
Le altre sette pagine conservano integralmente le revisioni e i valori
Effective, anche quando il candidato parser non coincide con essi.

`selection-plan.json`, accanto al summary, conserva la selezione ragionata,
i digest dei report, i blocchi e i riferimenti alle due letture da verificare.
Nessuna candidata è approvata per applicazione. Il tentativo di riuso del
journal dopo avanzamento concorrente della revisione è stato rifiutato;
un controllo mirato alla revisione **3554** ha confermato baseline e protezioni
invariate per tutte e nove, senza ripetere la scansione o il parsing.
Il report completo resta correttamente attribuito alla revisione 3551.

33 test mirati passati fra regola e workflow; ulteriormente rieseguiti i test
del workflow dopo il miglioramento del messaggio di errore CLI. Per una nuova
scansione a revisione diversa scegliere una nuova cartella output: non
riattribuire i risultati precedenti alla revisione corrente.

## Verifica visiva successiva delle due p107

La verifica dei PDF originali, con SHA controllati e rendering delle due
pagine identico, conferma un solo cartellino logico. Sono state controllate
tutte le 31 righe, il periodo, le colonne E/U e i passaggi a mezzanotte:
**35 candidati confermati, 4 ulteriori occorrenze stampate omesse dal parser,
39 timbrature complessive da contare una sola volta**. La diversa associazione
di data è stata risolta sul documento. Resta una sola entrata spaiata, con
anomalia dispari esplicitamente stampata; nessuna uscita viene inventata.
Diagnostica a 12 ore: 19 coppie; pairing operativo a 16 ore invariato.

Prove e trascrizione completa sono locali in `pdf-verification/` sotto la
cartella del replay: `verification.json`, `verifica.md`, `sources.json`,
`current-baselines.json` e rendering originali. `selection-plan.json` conserva
i blocchi storici e collega il nuovo esito. Alla verifica in sola lettura
rev3560 entrambe le pagine avevano zero eventi Effective e nessuna fonte o
review rilevata. Non sono stati cambiati parser, layout, fonti, revisioni o
dati LIVE. L'esito documentale non è un'applicazione: l'eventuale integrazione
deve gestire il duplicato una sola volta e ricontrollare la baseline corrente.

Successivamente autorizzata e completata l'ammissione documentale delle 39
occorrenze alla revisione LIVE 3561: una sola pagina destinataria, copia
duplicata invariata, zero perdite o modifiche precedenti. Prove, backup e
postcondizioni in `admission-39/live/`. Questo ingresso indipendente non
modifica la regola del parser. Explorer pubblicato mostra tutte le 39
timbrature, ma conserva un'etichetta generica nell'elenco e non abilita
l'overlay; dettaglio origine documentale corretto. La pagina resta da
revisionare. Contratto e limiti in [documentary_additions.md](../documentary_additions.md).
