# F3: priorita al parser quando il token OCR esiste

Il singolo recupero P2 Pisa AUSL2026 ha verificato quattro occorrenze
stampate (Febbraio 2016, giorni 29 U13:30, 16 U14:00, 03 U13:57, 25 U13:57)
assenti da Effective e da 4.884 eventi READY dello stesso dipendente nel
lotto. P2 era gia summary/zero righe/zero READY/92 gap. Due clock
possedevano gia la U esplicita, altri due l'ora corretta con U non
riconosciuta. La rilettura OCR ha confermato i token e ripristinato il
marker, non ha risolto l'omissione strutturale del parser/classificatore.
Non chiamare queste quattro occorrenze quattro nuovi clock estratti
dall'OCR: sono quattro occorrenze stampate confermate, mancanti dalla
composizione corrente. Nessuna pubblicazione. P2 e ora gia esposta/reviewed,
quindi non deve tornare in una nuova coda operativa.

Ledger indipendente: `runs/diagnostics/unified-closure-20261227/targeted-ocr-preflight/p2-independent-validation/validation-ledger.json`,
ID 76926798dc67b4928f92fceedfae7bf4de08b5048424dde42df38926e34d9850.

## Rilevamento metadati, non nuova lettura PDF

`rank_targeted_f3_pages.py` riusa il sealed scoped B1 127 e il frame
screen precedente. Usa solo PK Workspace correnti, source/layout identity,
clock context e date stampate ricavate dal layout congelato. Confronta
multinsiemi di clock espliciti completi, data/giorno osservati e fascia
E/U con piu ancore indipendenti, con Parsed ed Effective. Se una parte delle
occorrenze duplicate e rappresentata, non sceglie arbitrariamente quale
singolo token manchi. I candidati sono ipotesi, non truth, e possono
contenere OCR errato anche se la confidence e alta.
I clock ambigui e malformati sono separati (servono trace/frame/prior
guard prima di una lettura locale), non sommare come recuperi. La soglia
storica OCR 65 separa le confidence alte; il conteggio alto e un lower
bound in caso di duplicati non attribuibili.

Primo run 53 pagine, senza le quattro sorgenti del frame pilot: 33 esatti
potenzialmente mancanti e 10 ambigui; un solo gruppo PDF La Spezia positivo.
Top P108 con sette clock espliciti, summary e zero righe. Eseguita solo
prova geometrica locale sul top; prova raster forte ma alcuni controlli
visuali hanno bordi/fine parola parzialmente tagliati. P108 resta HOLD per
attestazione indipendente, non certificato, nessuna nuova lettura OCR.

Secondo run 43 altre pagine fisiche delle sorgenti precedenti, escluse le
quattro pagine esatte P2, P50, P19, P51. Non ripete alcuna pagina del primo
run e non apre PDF. Aggregato sigillato:

- 127 scoped = 27 deskew non nullo HOLD +100 senza deskew.
- 100 senza deskew = 96 metadati esaminati +4 esposti gia nel frame pilot.
- 225 clock espliciti di contesto senza omologo Parsed o Effective,
  **221 confidence >=65** come lower bound; 67 ambigui.
- Zero clock gia rappresentati nella classe selezionata, zero differenze
  puramente Composition. Non implica nessuna anomalia Composition altrove.
- Due gruppi PDF: Pisa AUSL2026 altre 10 pagine, 192 letterali (188 alte),
  57 ambigui; La Spezia 12 pagine, 33 letterali (33 alte), 10 ambigui.
  Tutte le pagine positive hanno zero righe parser e summary (una cover),
  prova di una famiglia di sintomi compatibile con parsing/classificazione;
  la causa di ciascun evento richiede validazione.
- Nessuna nuova OCR, nessuna pubblicazione o attivazione, nessun cambio
  di stato/gap. I 225 non sono timbrature recuperate certe.

Riferimento esatto: `runs/diagnostics/unified-closure-20261227/targeted-ocr-preflight/high-yield-rank-remaining/ranking.json`,
ID d710fb8e6ce69435907c1cce82bea80b18be707313455f450523b62cfb6d9ad4.
Campo `aggregate.source_groups`: digest fonte, lot, ref/page, tuple/ancore
e status per pagina. Queste sono le coorti candidate per il parser-only
shadow replay, precedenti prove di review preservate. Non sommare a
gold o dichiarare prevalenza. Il primo report
`high-yield-rank-pilot/ranking.json` e ID
23a57079d12b28d5e4c1dbe68c4d7df5ba06df32870f912dffcdcdceabadaa97
rimane immutabile.

## Comando di completamento metadata-only

```powershell
$base='runs/diagnostics/unified-closure-20261227/review-history-inventory/candidate-reconciliation'; $out='runs/diagnostics/unified-closure-20261227/targeted-ocr-preflight'; .venv\Scripts\python.exe src/scripts/rank_targeted_f3_pages.py --scope "$base/scoped-b1-pilot-attestation.json" --scope-sha 99ac051d646ecb7d4481dd9ab547676466505f9918e559ca2e0e8fc5ee1307aa --source-ledger "$base/eligibility-ledger-v2.json" --frame-report "$out/scoped-b1-pilot.json" --previous-frame "$out/frame-attestation-pilot/report.json" --remaining-after "$out/high-yield-rank-pilot/ranking.json" --revision 3505 --out "$out/high-yield-rank-remaining"
```

Primo campione 53 pagine 0,7 s; secondo 43 pagine 0,6 s di letture
metadati (totale consumer 0,7 s), nessun PDF. Il primo puo facoltativamente
usare `--attest` per al massimo 5 prove frame su fonti distinte, il secondo
lo vieta. Non ripetere i run gia conclusi. `--json` per reason/detail,
default breve, output diagnostico isolato.

## Ordine operativo

1. Parser-only shadow sui due PDF e pagine scope precise, separare famiglia
   dei giorni/righe non interpretate dalla classificazione summary. Prima
   test di regressione e controllo fonti; nessun rerun OCR per 221 token
   letterali ad alta confidence soltanto per riottenere lo stesso testo.
2. Verificare le tuple candidate con prova fisica (non dedurre nuove date
   da sequenza). Se il parser non consegue la lettura, diagnostica causa
   e HOLD. Le 67 ambigue possono diventare OCR locale soltanto dopo
   filtro di trace, geometria e prior history. Non leggere regioni gia
   lette o pagine precedentemente reviewed. Non mutare canonical.
3. Contare recuperi certi unici/minuto solo dopo prova e confronto
   Effective; 225 non e un obiettivo di incremento garantito.
