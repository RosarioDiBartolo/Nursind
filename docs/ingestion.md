# Ingestion

```powershell
.\.venv\Scripts\python.exe src\scripts\scan.py --run "runs/Blocco 2-input"
.\.venv\Scripts\python.exe src\scripts\extract_documents.py --run "runs/Blocco 2-input"
```

Both scripts resolve the block `config.json` and lot manifest. Scan publishes the inventory
in the Workspace. Document extraction consumes included assignments and writes
employee manifests plus `documents/docs/*.json`.

Implementation: `core.drive.scan`, `core.documents`, and shared `core.drive`
helpers.

## Standalone PDF collection

Use the [Collect commands](../PIPELINE_COMMANDS.md#collect-original-pdfs-without-ocr-or-parsing)
from a stable checkout with a single writer per lot. Scan owns discovery,
revision changes and removals. Collect reads included assignments, uses
`extract_documents.download_workers` (fallback `workers`, default 8), and
confirms its own S1 receipts under the lot lease. It never confirms Extract.
Each lot shares one temporary download per archive. Only validated PDFs
are published in `runs/sources/<sha256>.pdf`. Historical hashes constrain
repair. A mismatch leaves a gap. Review unversioned legacy sources before
changing their assignment. A revision conflict requires Scan Refresh.

Read `<lot>/artifacts/collect_pdfs/report.json` and the selected lots in
`<run>/collect_pdfs/report.json`. Coverage counts logical assignments, while
unique PDFs and disk bytes are deduplicated by digest. Transfer counters
cover Collect only. An empty lot has no percentage. An unverified inventory
has no denominator. Verify records invalid receipts before attempting repair,
then reports repaired assignments separately. A normal repeat trusts the ledger
without reopening completed PDFs. Use `--steps collect_pdfs --verify` to
audit stored bytes. Exit 0 means success, 2 partial or interrupted, 1 execution
error. Standard and verbose stdout include a short summary and report path.
Use `--json` for full results. Progress goes to stderr.

## Offline extraction

Use `run_pipeline.py --run $run --lot $lot --steps extract_documents --offline`
after Collect, with the persistent task engine and any OCR models installed locally.
The flag accepts Extract alone. Direct extraction without the flag still supports Drive.
The offline coordinator checks each pending assignment against the complete Scan
inventory and the Collect receipt, including the revision, ZIP member, size and
SHA-256. It opens the verified copy in `runs/sources` even if a local original
has moved. It never authenticates, queries Drive or repairs a source over the network.
RapidOCR weights are checked locally before starting OCR workers.

Resume trusts completed Extract checkpoints. Add `--verify` to audit those
receipts and stored PDFs too. Offline `--refresh` has the same scope as Verify.
Switching modes preserves compatible document and page checkpoints.

The one-line summary and `<lot>/artifacts/documents/offline.report.json`
show available inputs (including completed assignments), reused documents,
blocked inputs and pending work (including blocked inputs). The report records
the reason per blocked assignment and links to the extraction outputs when written.
In `extract_documents/progress.json`, blocked assignments count as skipped
for this batch and stay pending in the ledger. Coverage counts confirmed
Extract results. A repeat with nothing to extract has a zero-sized batch.
Use `--json` for structured lot outcomes. Progress is written to stderr even
without `--verbose`. Exit 0 means success, 2 partial or interrupted, 1 execution error.

- For missing or invalid receipts or missing or damaged PDFs, run
  `--steps collect_pdfs --verify` separately with access to the originals.
- For a changed revision run `--steps scan --refresh`, then `--steps collect_pdfs`.
- Repeat offline Extract. Blocked assignments remain pending without consuming
  the extraction retry budget. Completed documents stay available.

## Bounded extraction scheduling

The default executor now uses persistent document/page tasks, disk snapshots and
a shared CPU pool. See [task execution](task_execution.md) for configuration,
recovery, compatibility and resource limits. The byte-buffer executor described
below is retained when `task_engine` is false.

Downloads use threads; PDF parsing and local OCR use separate extraction processes.
`download_workers` overrides `workers` (default 8). The ordinary pipeline defaults
to one extraction process; set `extract_workers` explicitly to use more CPU cores.
For a throughput comparison, try 1, 2 and 4 extraction workers on representative
documents, with `max_in_flight` around twice the extraction worker count.

The coordinator keeps at most `download_workers` download futures/results and
`max_in_flight` extraction futures. A completed download is released after its
bytes are handed to the extraction pool; extraction completions are collected
even while other downloads are slow. These are document-count limits, not a hard
RAM budget: individual PDFs, process transfers, rendered images and output layouts
still consume memory. Raising `max_in_flight` does not raise CPU parallelism.

ZIP downloads share a run-scoped, thread-safe LRU cache with a 256 MiB byte budget.
Concurrent members of the same archive share its download. Archives larger than
the budget are usable but not retained, so a later request may download them again.
The cache budget does not include active downloads or member decompression buffers.
Drive chunks retry transient failures up to three times using the Google client's
randomized exponential backoff. Permanent failures still become document issues.

Native extraction reuses one PDF opening for text-layer checks, normal/vertical
text selection and layout. Document-wide selection rules are preserved. Mixed
native/OCR extraction also reuses the vertical result for quality reporting.
Pages within each document remain sequential; increasing extraction workers helps
multiple documents, but does not split one large PDF among processes.

## Local OCR for scanned pages

OCR uses a bounded adaptive strategy on scanned pages. Dense, weak readings are
checked with smaller previews at 90, 270 and 180 degrees, and the full-resolution
retry must improve observed attendance structure. Strong sideways glyph geometry
triggers these previews before a full-resolution OCR pass in the original orientation.
An ordered sequence of at least
six printed day labels suffices even when the title has been cut off; a title
and at least three days also provide positive evidence. Small skew is corrected
only when multiple consistent long horizontal strokes support it. Word and line
boxes are mapped back through the inverse affine transform, so the existing
viewer coordinate space stays unchanged. `rotation_ccw` still describes the
quarter-turn relative to the source PDF; `ocr_deskew_degrees` is diagnostic only.

OCR remains opt-in (`enabled: true`). New RapidOCR readings use PP-OCRv6 Medium
(`ocr_engine=PP-OCRv6-medium`, ONNX Runtime CPU by default). Both detection and
recognition use the CH Medium models with classification disabled. Tesseract
requires an explicit engine selection or `fallback: true`. A successful fallback
records `ocr_engine=tesseract` and `ocr_fallback=true`.
Native PDF extraction retains the existing pdfplumber contract and
uses PyMuPDF to recover weak native text layers where supported. Raster
preparation uses OpenCV. No page is sent to an external OCR service.

Weak page readings may retry after illumination correction, grayscale conversion
and noise suppression, but the result must improve structural evidence. On
attendance tables the regional retry reads observed day, period, header and
positively identified punch-column bands. Numeric candidates must match observed
row and column geometry; existing valid clocks are retained and disagreement is
recorded as `ocr_conflict`. Recovery counters are stored in `ocr_table_recovery`.

Install Python dependencies with `python -m pip install -r requirements.txt`.
RapidOCR loads `PP-OCRv6_det_medium.onnx` and `PP-OCRv6_rec_medium.onnx` from
`runs/diagnostics/ocr-v6-medium-20261228/weights/` under the repository root.
Set `NURSIND_OCR_WEIGHTS` to an absolute directory to use a different local
installation. Keep these files outside Git. Extract verifies the SHA-256 digests
in `core.documents.offline_sources.MEDIUM_WEIGHTS` at preflight and model load.
Missing or damaged weights stop startup. There is no automatic download.
The extraction fingerprint includes both files, the model and the input profile.

The operational profile `extract_documents_raster_v1` uses the configured DPI,
orientation and retries. The diagnostic 2200 px thumbnail has a different raster
contract. Valid prior checkpoints retain their original engine and are reused
until explicitly refreshed. A resumed run alone cannot certify Medium coverage.
Pages with adequate native text can bypass OCR regardless of page classification.

For ordinary Extract with RapidOCR enabled on CPU, omitting `ocr.threads` selects
two intra-op threads per extraction worker. Explicit values, including one, take
precedence. Tesseract, GPU, benchmark profiles and stored worker settings keep
their own defaults. Blocco 1 specifies two threads, Blocco 2-input inherits two.
Their base settings use `extract_workers=2`, for up to four intra-op threads per
block. The ROMA 4 override sets six extraction workers. This can request twelve
intra-op threads on the current eight logical CPUs and triggers a warning.
The general `workers` setting controls the default for downloads.

The default 120 s timeout bounds each worker request, including first model load.
Dense scans and concurrent workers can exceed it. Check `rapidocr_timeout` and
the model, page, elapsed time and fallback setting in the log before any retry.

To enable the optional Tesseract fallback, install Tesseract 5
and the `ita` and `eng` language data following the
[official installation guidance](https://tesseract-ocr.github.io/tessdoc/Installation.html).
On Windows, the standard `C:/Program Files/Tesseract-OCR/tesseract.exe` location
is detected automatically; otherwise add it to PATH or configure `executable`.
Check the installation with `tesseract --list-langs` (or its full executable path).

Merge the following into `steps.extract_documents` in the block `config.json`:

```json
{
  "extract_workers": 1,
  "max_in_flight": 2,
  "ocr": {
    "enabled": true,
    "engine": "rapidocr",
    "fallback": false,
    "gpu": false,
    "threads": 2,
    "language": "ita+eng",
    "dpi": 300,
    "psm": 6,
    "timeout_seconds": 120,
    "auto_orient": true,
    "deskew": true,
    "preprocess": true,
    "region_ocr": true
  }
}
```

One extraction worker and one OCR thread are appropriate starting values
for the i7-3770 / 32 GB RAM machine. Pages are processed sequentially within each
document. The default limit is 25 million rendered pixels per page; oversized
pages are rendered at a reduced DPI. Page images are passed in memory via PNG
to a reusable, bounded local RapidOCR subprocess (or to Tesseract via stdin).
Downloads from Drive retain their existing behavior.

Run the usual `src/scripts/extract_documents.py` command. The extraction and full
pipeline notebooks also read `ocr` from the same configuration. The single- and
multi-document core services accept an optional `OcrOptions` instance.

With the default persistent task executor a normal Extract Documents run retries
failed/missing tasks and reuses compatible native, OCR and blank checkpoints
regardless of the current OCR implementation or settings. Use an explicit
file-ID or page refresh to apply the new OCR retroactively; see
[task execution](task_execution.md#compatibility-policy-m05).

### Page selection and outputs

When enabled, native normal/vertical extraction is selected per page with the
existing quality scoring. OCR is used for visible content without usable text,
substantial low-quality native text (or replacement characters), or large image regions without sufficient native text.
Defaults: image regions covering at least 25% of the page need at least 100 native
characters and 5 native lines inside the region. These thresholds are heuristic,
not proof that a page is complete; large photos can also trigger OCR. Configure
`min_native_chars`, `min_native_lines`, and `min_image_area_ratio` to tune them.
The PSM 6 setting applies only to the Tesseract engine/fallback. The four adaptive
options above default to true for OCR-enabled extraction and can be individually
disabled. Low-quality primary readings may be retried after grayscale/denoise;
a higher confidence alone does not justify replacing an attendance layout.
Raster requests are in-memory; no temporary raster files are needed.

When a coherent printed daily sequence establishes table geometry, the extractor
can re-read the header, the day column and positively labelled entry/exit strips.
The day and punch regions use restricted OCR alphabets; long rules may be removed
in the retry image only. Each page has a bounded number of region retries.
New clocks must be valid, located in an observed row and a positively labelled
column; conflicting valid primary readings are retained, not silently replaced.
The layout records `ocr_table_recovery` counters for added header/period/day/punch
evidence and disagreements, `ocr_source` on recovered words, and optional retry
failures. Coordinates always refer to the original upright page. An absent
printed header or period is not reconstructed from adjacent pages.

OCR detection/word boxes are converted from image pixels to PDF points and grouped into the
same canonical line structure used by the parsers. Native pages retain their
original layout. Entirely empty PDF pages retain their page positions. Scanned
pages producing no recognized words fail explicitly unless a conservative raster
check also finds an empty interior (scanner edge shadows are ignored). Such blank
scans retain their page number and `blank` method without an extraction error.

For OCR attendance pages with at least three recognized day rows (or six explicit
E/U punches when weekday labels are damaged) and no textual
month/year in the upper header, the extractor also reads isolated text bands in
the upper-right period cell. Only an unambiguous printed month and four-digit
year are merged into the canonical layout, using the original PDF coordinates.
Unresolved cell lines are retried inside the table borders to avoid recognizing
vertical rules as characters attached to the year.
Daily punches are preserved; no date is inferred from neighboring pages or print
timestamps. This is a fallback for the default PSM 6 table segmentation.

Atomic publication retries access-denied errors six times with bounded backoff.
If an entire range still fails, assembly validates and retains independently
saved pages from the directory bound to the source hash and checkpoint contract.
Missing or corrupt checkpoints remain explicit page errors.

Artifacts retain schema `text_layout_v1`, with additive extraction metadata:

- `selected_mode`: `normal`, `vertical`, `ocr`, or `mixed`.
- `has_text_layer`: whether **any original page** had native PDF characters; an
  OCR-only document remains `false` even after successful extraction.
- `pages`: page number, selected method (`normal`, `vertical`, `ocr`, `blank`),
  original text-layer presence, OCR reason, quality scores, and OCR confidence.
- `ocr_pages`: count of pages actually processed with OCR.
- OCR words include engine-specific `confidence` (0–100). Page `ocr_confidence` is its
  arithmetic word mean, not a calibrated probability or guarantee of correctness.

Reports count `used_ocr` documents and `ocr_pages`. Missing executables or language
packs fail runtime preflight before indexes are changed. The extractor lowers rendering DPI to stay within the pixel budget. A page-level
failure preserves usable native text and the remaining pages. Partial documents
record numbered `page_errors` in extraction metadata and the run report. When
no page yields usable text or verified blank evidence the document is excluded. Existing exclusion/reprocessing behavior still applies.

The extractor does not infer missing punches or fix OCR numbers silently.
Quality gaps use concrete token, row and layout evidence, not the page mean
confidence. The existing crop benchmark informed the engine choice; end-to-end
quality should be assessed after publishing Parsed/Effective.

Pilot (Grosseto, 18 December 2026, 300 DPI, five manually checked pages):
the stored canonical layouts matched 51/130 expected clocks in the printed
row and punch area; M1–M3 matched 74/130, with four wrong clocks in both
layouts and no spurious clocks in the two empty-table controls. The difficult,
sideways B9 and title-less D6 were rechecked after optimizing the orientation
preflight: 44.6 s and 22.7 s respectively, including regional retries. A
separate four-thread engine benchmark on manually bounded crops found
Tesseract 50/130 (median 1.51 s) and legacy RapidOCR before the Medium change
119/130 (median 3.29 s, six false/wrong clocks). These figures describe crop
accuracy. The incremental workflow preserves compatible readings. Refreshing
older results requires an explicit request.

### Monitoraggio di Extract e Collect

I comandi canonici aggiornano il pannello su stderr in un terminale interattivo.
Con stderr rediretto scrivono righe aggregate a livello INFO all’avvio, ai cambi
di fase, alla fine e almeno ogni 15 secondi durante gli stalli. La stessa
fotografia viene pubblicata atomicamente in ciascun lotto:

- `artifacts/extract_documents/progress.json`
- `artifacts/collect_pdfs/progress.json`

La versione 1 espone l’identità dell’esecuzione, l’ora UTC di pubblicazione, lo
stato della fase, i tempi, la copertura del lotto e i contatori del batch.
Extract misura il batch selezionato dai checkpoint e registra a parte la
copertura già confermata, anche quando Resume trova zero documenti da eseguire.
Per Collect il batch è l’inventario incluso e comprende le ricevute riutilizzate.
I contatori dei retry descrivono tentativi eseguiti. Gli slot assegnati possono
includere task ancora in coda. La velocità e l’ETA richiedono misure recenti.
I byte di Collect misurano il traffico effettivo, inclusi i byte già ricevuti
prima di un errore. I membri di uno ZIP condividono il trasferimento
dell’archivio. I report di copertura conservano i dettagli operativi.

Lo stdout predefinito contiene un riepilogo breve. `--verbose` mantiene il
riepilogo, aggiungendo diagnostica su stderr. `--json` restituisce il risultato
strutturato con i riferimenti ai report e alle fotografie dei singoli lotti.
Un esito parziale o interrotto restituisce codice 2.

Drive scanning and local/ZIP PDF discovery ignore macOS AppleDouble `._*` sidecars
and `__MACOSX` containers. Drive sidecars are reported with reason `macos_metadata`;
ZIP member discovery omits them. Such entries are metadata, not document PDFs.

### Estrazione da elenco di file Drive

Da PowerShell, per elaborare un CSV con intestazione `file_id` o `file_url` e produrre i riepiloghi per dipendente:

```powershell
.\.venv\Scripts\python.exe src\scripts\map_drive.py --config mapping-config.json --input-csv input.csv --through summarize_shifts
```

Senza `--input-csv`, lo step `scan` percorre la cartella Drive configurata e scrive `mapping/scan/inventory.csv`. L'estrazione considera i PDF. Gli eventuali termini di esclusione si configurano in `steps.scan.exclude_terms`. Per rianalizzare i JSON locali usare `--from extract_events --through summarize_shifts`.

In `mapping/events/`, `files.csv` riporta lo stato di ogni file, `file_employees.csv` elenca le associazioni e `identity_coverage.csv` conta le pagine di timbrature per parser ed esito. In `mapping/grouped/`, `current.txt` contiene il nome della cartella della generazione corrente. Ogni gruppo contiene gli input sotto `events/` e i risultati degli step richiesti. Gli elementi senza attribuzione restano in `unresolved/`.

Un codice fiscale o una matricola con azienda riconosciuta permette di unire file distinti. Con il solo nome il gruppo ha ambito documento. Per confermare un collegamento tra file passare `--identities abbinamenti.csv` con colonne `file_id,employee,employee_id` allo step `group_by_employee`.

### Ripresa selettiva dei conteggi del Blocco 1

Per aggiornare esclusivamente `lacune_file.csv` e `lacune_file.pdf` nelle
consegne esistenti, senza estrazione, OCR, filtro o conteggi:

```powershell
.\.venv\Scripts\python.exe src\scripts\crea_consegna.py --blocco "runs/Blocco 1" --solo-lacune
```

La modalità legge `Consegna/<gruppo>/copertura_file.csv`, mantenendo gli altri
output invariati. Le lacune comprendono file senza eventi ed errori di parsing
o estrazione, anche parziali. Timbrature senza coppia e filtri di mezzanotte
restano diagnostici nella copertura e non costituiscono da soli una lacuna.
La copertura salvata rappresenta la consegna: questa modalità non aggiorna
la copertura da eventuali elaborazioni successive dei lotti.

`src/scripts/ricalcola_lacune.py` legge i rami da `Consegna/<gruppo>/copertura_cartelle.csv`.
La modalita ordinaria riusa gli eventi filtrati. Se manca il CSV degli eventi, lo
rigenera dai manifest disponibili. Se manca il filtro mezzanotte o precede il CSV
grezzo, aggiorna il filtro. I conteggi CSV ed Excel e lo stato per la ripresa sono
in `runs/Blocco 1/Ricalcolo/<gruppo>/`. Il ricalcolo unisce i lotti della stessa
azienda prima di abbinare le entrate e le uscite di ogni dipendente.

```powershell
.\.venv\Scripts\python.exe src\scripts\ricalcola_lacune.py
.\.venv\Scripts\python.exe src\scripts\ricalcola_lacune.py --recupera --gruppo "Pisa AOUP"
```

Con `--recupera` lo script confronta gli ID dei candidati dello scan con gli eventi
grezzi attuali. Riusa il parser gia eseguito quando la pagina risulta registrata
e aggiornata. Per i documenti mancanti o i cartellini espliciti a zero con pagine
OCR tenta l'originale locale o Drive e registra le lacune residue. `--offline`
limita la ricerca agli originali locali. Un errore su un gruppo compare in
`errore_gruppo.json` e gli altri gruppi proseguono. Il codice di uscita 2 indica
che restano casi da verificare. I risultati sono distinti dagli elaborati pubblicati
in `Consegna`.

Failed re-extractions with `preserve_existing_on_failure` retain a content-addressed copy under `.backups/documents`, outside active manifests. The old document is excluded from subsequent event extraction.
## Opt-in OCR profiling

Set `extract_documents.profile_ocr: true` in the pipeline configuration
(under the same extraction settings as `task_engine` and `ocr`; the
persistent task engine is required). Profiling is off by default. It records
only newly executed OCR calls and does not change document or page cache
identities. A resume with all documents already complete produces a summary
with zero new OCR calls without touching their extraction JSON.

Diagnostics are written separately, under `ocr_profiles/<run-id>/` inside
the extraction output directory, with per-range JSON and `summary.json`.
The extraction report links the summary. Each invocation has a fresh profiling
directory; it does not overwrite previous measurements. The same timing
definitions are used in isolated benchmark experiments (see [benchmark.md](benchmark.md)).

## Recupero mirato dei token OCR (shadow)

Dopo un Extract completato, senza ripetere l'OCR integrale:

```powershell
py src/scripts/recover_ocr.py --run "runs/Blocco 1" --lot "Pisa AOUP/2026" --limit 20
```

`--reason invalid_clock` limita il recupero prioritario agli orari impossibili.
`--limit` limita le nuove pagine per lotto; una ripresa riusa i checkpoint
compatibili e prosegue sulle pagine successive. Ometterlo per tutto il lotto.
`--max-cells` (default 32) limita le celle per pagina ed entra nell'identita del
checkpoint; le celle oltre il limite restano esplicitamente rinviate.

La stessa operazione si puo includere in Extract:

```powershell
py src/scripts/run_pipeline.py --run "runs/Blocco 1" --resume --steps extract_documents --ocr-recovery
```

Il flag e opzionale e attiva soltanto la produzione di evidenza. Un problema
nel recupero shadow non rende invalido Extract, e non ferma Parse. Non modifica
layout, ricevute Extract, integrati AI/manuali, Parsed o PDF. Il recupero dei
valori assenti senza bounding box resta in carico alle strategie regionali
preesistenti (OCR della tabella/riga); nessuna cella vuota viene inventata.

Vengono candidati esclusivamente orari con E/U esplicita, sintassi impossibile
oppure confidenza del token inferiore a 65, non durate e date di stampa.
Il ritaglio rispetta la rotazione documentata, con due letture del medesimo
modello (300 DPI, e 450 DPI con contrasto), senza text detection. Le due letture
sono evidenze correlate: anche se concordi e con score >=85%, non sono ground
truth. `same_reading` ripete il valore iniziale, `suggested_invalid_repair`
propone un valore valido per un orario impossibile, `review_changed_valid`
segnala un cambiamento di un orario gia formalmente valido. Gli altri casi
rimangono irrisolti. La confidenza non autorizza sovrascritture.

`<lot>/artifacts/ocr_recovery/report.json` collega i checkpoint per pagina
in `ocr_recovery/pages/`, identificati da sorgente SHA-256, layout, documento,
numero pagina e policy. Il report contiene contatori, errori, attese e
riferimenti ai risultati; ogni checkpoint conserva bbox, vecchio token, le
letture alternative, score e decisione. Solo ricevute Extract completate sono
ammesse; i documenti non completati restano esplicitamente fuori dalla scansione.
`--json` restituisce dati strutturati; stato `warning` indica lavoro parziale,
incluso un limite intenzionale. La modalita shadow non attiva alcuna correzione,
finche un benchmark indipendente non dimostri sia recupero sia assenza di danni.

### Approvazione e consumo in Parse

Il report shadow non viene applicato automaticamente. Il file locale
`<lot>/artifacts/ocr_recovery/approved.json` (schema
`nursind.ocr_recovery.approved.v1`) contiene esclusivamente gli edit approvati,
con identita lotto/file, hash sorgente e layout, pagina, indice, bbox, testo
originale, orario verificato, tipo di prova e score delle letture. Non va
versionato nel Git. Parse verifica ogni ancoraggio, applica una vista in
memoria del layout senza riscrivere Extract, conserva testo/confidenza
originali nella provenienza e ricostruisce solo le righe interessate.

Gli edit visualmente verificati possono cambiare il valore; le corroborazioni
possono aggiornare l'evidenza numerica ma non cambiano il testo. Un suffisso
stampato non viene rimosso; la confidenza dell'orario e distinta da quella
della sigla. Modifiche all'overlay cambiano le identita dei soli documenti
interessati e il manifest Parsed; un consumer rifiuta una revisione obsoleta.
Un PDF Drive confermato a 0 byte e censito tra i filtrati come `empty_pdf_source`:
non viene cancellato e non viene contato come estratto. Non e un OCR fallito.
