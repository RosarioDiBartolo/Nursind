# Pipeline Audit: supplemento diagnostico Codex50 / Luna-Terra

Questo consumer riusa le ricevute storiche della revisione 3505, separate dal gold Astra.
Non modifica la policy dell'audit SQLite (che sigilla tutti i moduli del package),
il Workspace, i journal produttori, le osservazioni o le integrazioni. I 50 casi sono
`DEVELOPMENT_EXPOSED`, selezionati operativamente; i 10 casi Luna/Terra sono un
sottoinsieme esatto. Non sono un nuovo campione indipendente, né gold adjudicato.

Esecuzione dalla radice:

```powershell
.venv\Scripts\python.exe src/scripts/audit_diagnostic_supplement.py --codex runs/diagnostics/codex50-20261227 --models runs/diagnostics/luna-terra-10-20261227 --revision 3505 --out runs/diagnostics/pipeline-audit-v1-final-rev3505/codex-terra-diagnostic-supplement.json
```

Per default stampa solo il riepilogo; `--json` restituisce l'intero report, `--verbose`
abilita il logging dettagliato. Il percorso di output e immutabile: una nuova
esecuzione identica riusa il file; non sovrascrive un report diverso.

## Contratto e limiti

Verifica tutti i 9+8 file per SHA-256, l'identita e revisione delle 50 esposizioni
e dei pacchetti v2, il subset 10 del protocollo, gli stessi hash di immagine e
prompt per le due letture, e l'uguaglianza del riferimento Codex conservato nelle
20 risposte. Il confronto ricalcola i multinsiemi letterali data/ora/verso dai
CSV e dalle letture diagnostiche; nessun default per date/caratteri mancanti,
nessuna conversione di mezzanotte. Gli orari con riserve non entrano nelle
concordanze senza riserve. Per ripetizioni uguali non attribuisce arbitrariamente
la differenza a una posizione fisica. Gli hash PDF/layout e il contesto
Parsed/Effective sono quelli delle ricevute storiche sigillate: **non** e stata
rifatta la verifica dei PDF, del frame o della revisione live. Il supplemento
non equivale a prova operativa, pacchetto da importare o autorizzazione.

Integrazione con l'audit: consumare il JSON come rapporto supplementare
immutabile, usando `(lot,page_ref,source_digest,page_no,layout_revision)` per
l'associazione con eventuali record esistenti, e conservare la sua lineage in
report. Non sommare alle anomalie gold. Per l'esclusione da holdout, riusare i
50 record `pages[].exposure` (non aggiungere 10 duplicati) ed escludere l'intero
cluster PDF/sorgente. Non assumere disgiunzione da Astra senza verificare le
identita. Nessun nuovo database o modifica alla policy sigillata.

## Risultato e prossimi controlli per famiglia

Nel run reale: 1607 letture, 1441 complete, 371 assenti dalla stessa pagina
Effective, 25 occorrenze Effective non riconciliate. Le 85 prioritarie e le 65
concordanze Terra senza riserve non si sovrappongono per multinsieme
pagina/tupla: unione 150 candidate su 24 pagine, da verificare, non 150 nuove
timbrature. Il riferimento rimane una lettura Codex. Luna concorda 136/297,
Terra 296/297; senza riserve 134 e 275. Le 128 senza periodo, 4 date proposte
da pagina precedente, 20 cifre incerte e 14 confini di mezzanotte rimangono
espliciti HOLD di prova, con indici originali.

Le nove firme `DIAG_*` sono predicati eseguibili **solo** sulle ricevute
diagnostiche; non sono applicabili automaticamente alle 72.590 pagine senza
nuove prove di generalizzazione. Le firme esistenti di Pipeline Audit restano
utilizzabili per il censimento globale. Per le candidate usa il vocabolario
`UNRESOLVED_OCR_OR_PARSE` oppure `EFFECTIVE_REPRESENTATION_LOSS` (solo se
la stessa lettura risulta gia Parsed, ancora POTENTIAL_ONLY). Non si inferisce
la causa da una concordanza fra lettori.

| Famiglia | Pagine diagnostiche | Piano selettivo / guardia |
|---|---:|---|
| Riepilogo con E/U | 4 | Controllare identita stampa e righe; poi test classificatore/parser su layout simili e controlli negativi. |
| Decina giorno discordante | 2 | 20 coppie candidate (14+6); prova fisica di giorno/periodo, confronto stessa ora/verso, eventuale correzione stesso ID. Non aggiungere duplicati. |
| Periodo non provato | 5 | Verificare intestazione del documento e identita univoca; altrimenti HOLD. |
| Data di continuazione | 4 | Verificare pagina precedente, riga e identita, mai dedurre dalla sequenza. |
| Marcatori/qualificatori | 28 | Prova semantica per famiglia con controlli mensa, durate, marcatori e validita. |
| Cifre incerte | 6 | Rilettura visiva locale minima; non inferire orari. |
| Mezzanotte | 1 | Conservare data stampata e orario a cavallo dei giorni, non normalizzare senza regola provata. |
| Rotazione / frame non attestati | 8 | Attestazione per fonte/layout e trasformazione, controllo delle ancore. |
| Disaccordo di modello | 7 | Separare metadati assenti, errore di lettura e riserve; riesaminare solo il residuo non risolvibile con le evidenze esistenti. |

Correlazioni e sovrapposizioni restano in ciascuna pagina. Prima di ogni
CREATE/UPDATE/DELETE: verificare PDF e contesto, presenza su altre pagine e
identita, mantenere fonti AI/manuali, simulare composizione e delta consegna.
Nessuna cancellazione basata su una lettura non coincidente.
