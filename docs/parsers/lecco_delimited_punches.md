# Timbrature con marcatori e continuazioni a Lecco

**Pubblicazione non attivata.** La simulazione non protetta conserva tutte le
timbrature Effective per data, ora, verso e molteplicità. In 53 pagine,
508 eventi AI perdono il loro ID Effective a favore del corrispondente
evento del parser. La dichiarazione originale non va applicata. Il pilota protetto
descritto sotto differisce dal piano originale esclusivamente per
le 53 pagine a rischio, che restano esplicitamente HOLD, senza
attribuire loro una versione del parser non eseguita.

La correzione richiede la griglia osservata Ent1/Usc1/Ent2/Usc2 e le
intestazioni distinte Mens, Calc e Cont. In un token come
`16,29r!14,28!11,03` conserva la parola sorgente e legge il solo orario di
Usc2, dopo aver localizzato entrambi i separatori. Il verso proviene dalla
colonna. Una riga senza giorno, anche con orari privi di marcatore, eredita
il giorno della riga precedente solo se è fisicamente adiacente e i
separatori contabili e le colonne coincidono. Le ancore fisiche restano
sulla continuazione. I casi a geometria, posizione o data indimostrabile
producono un gap ancorato.

## Compatibilità selettiva

D9 verifica il fingerprint completo, il documento, l'input Extract,
il layout e l'origine di ciascuna pagina. Su un documento compatibile
la pubblicazione conserva le entità evento già esistenti quando valori,
ancora e riga coincidono. Le correzioni manuali restano legate alla stessa
evidenza.

I fingerprint seguenti sono stati verificati sul checkout Windows, per
il calendario 2026 e `max_unmatched_examples_per_file = 5`. I digest
1.1.5 e 1.1.6 sono stati riprodotti dai file Git di `54a2617` e
`4ae8282`, con le terminazioni del checkout che corrispondono ai manifest.
La dichiarazione D11 proposta conferma il primo passaggio.

| Parser | Fingerprint |
| --- | --- |
| 1.1.5, Workspace rev966 | `1cb956d18dd63326396d81fba5e19c5713c0774f86f03fcc8863bb93dd3aaf74` |
| 1.1.6, D11 | `af20e131104700dbee94924e2f78ab2c329295e9ad5d66bb1db50ed4f68177ff` |
| 1.1.7, Lecco | `2c53c996626207a66b7b4cae5453d8f8e063b76a8d145fe052af8cd4f6ba0b0f` |

Il passaggio da rev966 usa una dichiarazione composta. Il selettore
unisce il perimetro D11 a quello Lecco e ammette le pagine COMPLETE e
READY con i due pattern Lecco. Una pubblicazione intermedia D11
manterrebbe autentiche le origini 1.1.5 delle pagine riusate. D9
tratta un documento con origini miste come fallback integrale al passaggio
successivo.

Dichiarazione non protetta, conservata per riproducibilità del primo
pilota. Non inserirla nella configurazione operativa
`steps.extract_events.parser_patches` nell'override del lotto: non conserva 508 identità Effective.

```json
{
  "schema": "nursind.parser_patch.v1",
  "id": "D11-Lecco",
  "from": "1cb956d18dd63326396d81fba5e19c5713c0774f86f03fcc8863bb93dd3aaf74",
  "to": "2c53c996626207a66b7b4cae5453d8f8e063b76a8d145fe052af8cd4f6ba0b0f",
  "selector": "d11_lecco_delimited_punches.v1",
  "scope": "page"
}
```

Per un'origine uniforme già 1.1.6, usare il suo fingerprint come `from`,
l'ID `lecco-delimited-punches` e il selettore `lecco_delimited_punches.v1`.
Verificare `from` sul manifest e ricalcolare `to` nel checkout che esegue
il pilot.

```powershell
$python = ".\.venv\Scripts\python.exe"
& $python src/scripts/parser_compatibility.py --describe-current
& $python src/scripts/parser_compatibility.py $bundle
& $python src/scripts/parse_documents.py --run $isolatedRun --lot LECCO
```

`$bundle` contiene una dichiarazione con `from` e `to` esatti e i dati
sigillati di un documento. La seconda istruzione espone i target e i
riusi senza scrivere il Workspace. La terza istruzione pubblica nel pilot
isolato, dove il relativo config del blocco deve contenere la stessa
dichiarazione. Una seconda esecuzione riprende dalla generazione già
pubblicata. La selezione delle pagine COMPLETE dipende dalla dichiarazione
D9.

Sulla rev966 la dichiarazione composta seleziona 933 pagine e ne riusa
401. Dei 661 documenti, 172 sono riusati interamente, 82 riparsati
parzialmente e 407 riparsati interamente. Tutti superano la verifica
D9. D11 da solo seleziona 554 pagine. La dichiarazione composta
aggiunge 379 pagine al perimetro D11.

La proiezione Workspace richiede una verifica separata. Sullo snapshot
rev966, la transizione di policy può avanzare 653 checkpoint di
proiezione esistenti e lascia 8 documenti da ricomporre. La simulazione separata degli 8 documenti ha confrontato 286 pagine
e non ha rilevato differenze nelle timbrature o nelle loro identità.
La verifica della compatibilità di proiezione è distinta dal vincolo
HOLD. Un refresh che cambi revisione richiede una nuova validazione
esatta delle prove prima di qualsiasi Parse protetto.

```powershell
& $python src/scripts/workspace.py refresh --runs runs --block "Blocco 2-input" --lot LECCO --dry-run
# Solo dry-run: nessuna pubblicazione operativa autorizzata qui.
```

## Verifica offline della transizione composta

Il pilota ha eseguito Parse su 933 pagine di 489 documenti e ha
ricomposto Effective su tutti i 661 documenti con le 544 fonti AI
già attive, in circa 351 secondi. Ha conservato i 401 risultati Parsed
riusati. Una controprova ha ricalcolato quelle 401 pagine e verificato
anche gli ID evento e i gap operativi aperti. Le fonti manuali sono
state verificate nel pilot SQLite sintetico, perché la rev966 di Lecco
non ne contiene.

| Metrica | Delta |
| --- | ---: |
| Nuovi eventi Parsed | 1.516 |
| Eventi Parsed persi o con identità cambiata | 0 |
| Nuovi eventi Effective | 1.008 |
| Eventi Effective persi per data, ora, verso e molteplicità | 0 |
| Identità Effective precedenti sostituite | 508 |
| Pagine con nuovi eventi Effective | 173 |
| Documenti con nuovi eventi Effective | 160 |

Il piano e il report per pagina sono sotto
`runs/diagnostics/d11-rollout-20261226`, rispettivamente
`b2-lecco-d11-d9-rev966-plan.json` e `b2-lecco-d11-d9-rev966-report.json`.

## Ricontrollo del campione Lecco

Le pagine 9 e 13 del controllo cieco del 26/12/2026 coincidono integralmente
con il ledger visivo. Il parser recupera le 10 omissioni, con 30 e 82
eventi finali. Il replay del multinsieme data, ora e verso su 174 pagine
candidate e 14 controlli della revisione 966 ha prodotto 1.008 nuovi
eventi Parsed ed Effective in 173 pagine di 160 documenti, senza perdite
o variazioni nei controlli. Replay, conversione e composizione in memoria
hanno richiesto circa 85 secondi. I tre recuperi oltre il ledger
diagnostico sono celle Usc2 di continuazioni con `r!` sul confine Mens.
Il candidato della pagina in revisione con box a larghezza nulla rimane
un gap di geometria. Quattro pagine READY passano a REVIEW_REQUIRED per
data di continuazione indimostrabile o discordanza con il giorno della
settimana. I 38 eventi provenienti dalla fonte AI già attiva conservano
ID e valori. Il campione reale riparsato non conteneva fonti manuali.

Il pilot SQLite sintetico esercita la CLI Parse Documents su due
documenti. Rielabora una pagina READY per documento e aggiunge quattro
eventi a ciascuna. Le pagine di controllo e una correzione manuale già
attiva sono conservate. Il resume successivo riusa la generazione prodotta.

I 61 test mirati sono passati, compreso il pilot selettivo da entrambe
le versioni precedenti. Nella verifica iniziale, la suite estesa è
stata interrotta dopo 432 casi. Tutti i 9 errori osservati si
riproducono sulla base `4ae8282`.


## Protezione delle identità già pubblicate (HOLD)

Le 53 pagine con sostituzione di identità AI non contengono alcuna
delle 1.008 nuove timbrature Effective. Sono 33 AMBIGUOUS e 20 PARTIAL
nel Parsed originale: non sono compatibili e non devono entrare
nel normale insieme delle pagine riusate. La nuova disposizione
HOLD è distinta da parse e reuse. Mantiene interamente la pagina
originale, gli eventi, i gap e la provenienza del parser 1.1.5.
Nessuna migrazione o sostituzione di ID AI viene inventata.

La dichiarazione protetta contiene, oltre al normale contratto D9,
un oggetto hold con:

- generation: l'identità della pubblicazione Parsed di riferimento;
- workspace_revision: la revisione del Workspace verificata nel pilot;
- expected_ready_added: il delta esatto di timbrature READY (1008);
- pages: la mappa dei riferimenti da mantenere in HOLD, ciascuno
  vincolato a layout_revision, page_digest e al motivo
  effective_identity_not_migrated.

Questa dichiarazione è utilizzabile solamente con i selettori Lecco,
scope page ed esatti fingerprint from/to. Non si può ripiegare sul
Parse integrale se cambiano inventario, layout, documento, generazione,
revisione, configurazione o prove. Un HOLD non è una dichiarazione
di compatibilità con il parser 1.1.7. Una pubblicazione protetta
conserva il run e il fingerprint precedenti sulla pagina HOLD,
registrando la decisione hold nel manifest di compatibilità.

Prima dell'attivazione, la transazione verifica tutte le ricevute
e il digest originale di tutte le pagine HOLD, la revisione e la
generazione. Dopo la ricomposizione, ancora nella stessa transazione,
verifica il multinsieme delle identità READY (riferimento, ID,
data/ora/verso), tutte le righe delle fonti immutabili (incluse quelle
inattive) e il delta esatto. Ogni difformità annulla la transazione,
senza modificare la generazione visibile. I checkpoint privati
rimangono diagnostici. Un nuovo pilot è necessario se la revisione
globale muta; è possibile rivalidare la dichiarazione solo quando
manifest Lecco, fonti, PDF/layout e prove di identità sono identici.

### Esito del pilota protetto rev966 (26/12/2026)

Il replay ha verificato tutti i 661 documenti e le 1.334 pagine.
Sono state riparsate 880 pagine in 481 documenti, mantenute per
compatibilità 401 pagine e poste in HOLD 53 pagine (tutte con digest
identico alla baseline). Le 53 contengono le 508 identità AI a rischio,
ma nessuna delle nuove timbrature Effective.

| Metrica | Esito |
| --- | ---: |
| Nuovi eventi Parsed ed Effective | +1.008 |
| Pagine / documenti con nuovi eventi Effective | 173 / 160 |
| Eventi Parsed ed Effective precedenti persi o con ID cambiato | 0 |
| Eventi Effective precedenti con entità modificata | 0 |
| Eventi AI READY conservati | 1.475 / 1.475 |
| Pagine HOLD identiche alla baseline | 53 / 53 |
| Pagine READY con nuovi gap e passate a REVIEW_REQUIRED | 4 |

La controprova usa un Workspace SQLite separato con tutti i 661
documenti, non un replay delle sole entità. La baseline riprodotta
è identica alla rev966: 38.433 READY e 544 fonti (ID, payload, ref,
tipo, origine e stato attivo). Dopo il vero replace Parsed e la
ricomposizione dei 481 documenti, risultano 39.441 READY, +1.008,
zero ID/valori precedenti modificati, zero fonti perse o scollegate
e 53 pagine HOLD con digest originale confermato. L'integrity_check
SQLite è positivo. Durata complessiva 1088 secondi su PC con altri
runner in corso (884 secondi per il replay). Report e dichiarazione
sono nei file b2-lecco-protected-mini-rev966.json,
b2-lecco-protected-simulation-rev966.json e
b2-lecco-protected-plan-rev966.json sotto runs/diagnostics/d11-rollout-20261226.

I test sintetici CLI verificano selezione e resume, conservazione
di una revisione manuale, rifiuto della revisione obsoleta,
rollback transazionale su delta non previsto e blocco di nuove
versioni se si tenta di rimuovere un HOLD senza migrazione.
La suite mirata allargata ha superato 60 test, oltre al controllo
Ruff e diff.

Il candidato protetto rimane in diagnostica; nessuna modifica alle
configurazioni del lotto né esecuzione operativa. La migrazione
definitiva delle 53 pagine è un intervento separato, da dimostrare
per tutte le correzioni AI/manuali, prima di rimuovere gli HOLD.
La semplice rimozione della dichiarazione dalla configurazione non
sblocca una nuova pubblicazione per un lotto con HOLD attivi.
Il resume invariato della generazione già pubblicata resta consentito.
