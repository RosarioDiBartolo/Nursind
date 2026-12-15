# Copertura delle timbrature Effective

La metrica operativa confronta ogni osservazione event della revisione AI diretta
salvata nella pagina con una entità READY finale per la stessa chiave documentale
(data, ora, verso). Non usa le lacune del parser, le coordinate o l'associazione
alla riga come criterio di copertura. Una decisione confirmed/added non basta
se la chiave manca dalle entità finali. Le osservazioni uguali possono essere
rappresentate dallo stesso evento; il report separa anche chiavi uniche e
duplicati. Le integrazioni storiche già materializzate possono essere testimoni
READY, ma le loro letture grezze non entrano nel denominatore di questa
diagnostica delle revisioni AI dirette.

La percentuale è la rappresentazione delle osservazioni disponibili, non la
completezza certificata del PDF. Le pagine non revisionate, errori, parziali e
troncamenti sono distinti; senza osservazioni la percentuale è null. Le date
derivate usano per ora event_date della politica corrente. Il report distingue
periodo assente/ambiguo, giorno o verso mancante, conflitto e chiave non presente,
e conta separatamente gli attributi mancanti anche quando coesistono.

## Diagnostica senza pubblicazione

    python src/scripts/event_coverage.py --run "runs/Blocco 2-input"
    python src/scripts/event_coverage.py --run "runs/Blocco 2-input" --lot CATANZARO BENEVENTO --json

Report dettagliato per pagina e osservazioni non recuperate in
runs/<run>/diagnostics/event_coverage.json; --out permette un'altra destinazione
esterna agli artifacts. Lo stdout JSON contiene totali, lotti e percorso report.
Si leggono solo manifest attivi, report con checksum e documenti canonici.
Non vengono modificati eventi, integrazioni, lacune, generazioni o consegne.

Prossimo intervento: migliorare la risoluzione delle date dalle evidenze
esistenti (periodi di sezione, date di riga, sequenze corroborate), poi confrontare
la copertura prima/dopo e pubblicare la metrica nei riepiloghi e Explorer.
Nessuna nuova estrazione, OCR, parsing o chiamata AI.
