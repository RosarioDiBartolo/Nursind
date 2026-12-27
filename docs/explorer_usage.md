# Page evidence and Explorer

Existing event CSV columns are unchanged. Extra columns in
pages.csv describe relevance and independent evidence coverage, not measured
ground-truth recall. Never equate the old rows-with-events ratio with accuracy.

## Review rules

The five functional states are derived from residual gaps by
`core.semantic.page_state`. Review CLI and Explorer use the same selected
canonical generation (current Effective, otherwise Parsed). See the
[functional page state contract](functional_page_state.md). The original
parser labels are retained as documentary evidence and are not admission rules.

The generic attendance profile requires a printed attendance period, consistent
weekdays, three supported daily rows, and either explicit directions or
numbered entry/exit columns. A page-level fallback is attempted only when the
primary document parser has no rows, with positive unambiguous routing and
independent support for the proposed events. Existing recognized rows are not
replaced or unioned automatically.

## Artifacts

Run Parse Documents on the canonical document manifests.
The output includes:

- events.csv: unchanged event contract;
- pages.csv: quality_state, attendance_relevance, review_required,
  row_coverage, punch_coverage, direction_coverage, date_coverage, event_support,
  candidate_punches, unmatched_punches, uncertain_signals, quality_reasons;
- page_evidence.jsonl: per-page source anchors, recognized rows, printed
  column headers, parser event trace, and unresolved evidence;
- unresolved_evidence.csv: individual candidate gaps;
- review_queue.csv: pages selected for review.

Use the canonical Review CLI as the work list; raw parser review_queue.csv is
a diagnostic intermediate, not a functional selection. For isolated replay of only documents referenced in the review queue, run:

    python src/scripts/tools/replay_review.py --lot <artifact-root> --out <proposal-dir>

Replay retains the full document context but exports only selected pages as
proposals. It never automatically merges into operational events. Existing
lot-level resume still works; after accepting changes, rerun affected stages.

## Local Explorer

From the repository root, initialize the frontend submodule if needed:

    git submodule update --init --recursive
    npm --prefix tools/page-inspector install

Start the backend and Vite in separate terminals as described below.
The root opens Explorer at /runs. Neither of the previous Inspector pages
is shipped. No operational artifacts or personnel documents should be committed.
Remote access requires the authentication described in backend_deploy.md.

The existing API services for page classification, event revisions, revocation,
annotations and explicit merge remain available. The retired Inspector UI is
not required by the pipeline. Explorer currently provides manual gap review
and manual period entry; the old page/entity revision editor and annotation
UI are not exposed in Explorer. Historical revision and annotation data are
not deleted. Use the existing merge CLI to publish saved changes when required.

### Source PDFs

The API retrieves the original PDF using the canonical Drive file ID and verifies
the source hash when available. Explorer falls back to the layout reconstruction
when the PDF is unavailable; overlays require matching layout geometry and a
verified source hash for PDF display. Cached PDFs and annotations stay in the
backend state directory outside Git.

For lots imported into Workspace, PDF retrieval resolves the document from
the registered Parsed projection without waiting for a legacy parser
publication. The extracted source hash must still match the Workspace baseline,
when recorded, before the original PDF is returned. A pending parser job is
not cleared by viewing a document and still blocks synchronization and delivery.

### Validation

    python -m pytest tests/test_page_evidence.py tests/test_explorer.py tests/test_backend_api.py
    npm --prefix tools/page-inspector test
    npm --prefix tools/page-inspector run build

## Canonical parser source

For adopted V2 lots the server reads pages and events from the current `parsed` generation, diagnostics from its document JSON, and parser provenance from the generation's source receipt. The evidence view is a visualization of that canonical data, not a second parser publication. An interrupted or stale generation is never substituted silently with raw V1 events.

## Explorer

From the repository root, start the API and Vite in separate terminals.

```powershell
.venv\Scripts\python.exe src/scripts/serve.py --runs runs
npm --prefix tools/page-inspector run dev
```

Open `/runs` on Vite, or the site root (which opens `/runs`). There is no separate Inspector UI.
Examples include `/runs/Blocco%202-input/LATINA/artifacts/parsed`,
`/runs/Blocco%202-input/LATINA/artifacts/effective/to-review` and
`/runs/Blocco%202-input/LATINA/artifacts/effective/docs/{filename}/pages/4`.
Encode each segment separately. Employee and filename filters are in the URL.
Check copied URLs for personal information before sharing.

GET `/api/explorer` accepts a catalog lot ID from `/api/lots` and stage parsed or effective.
The optional generation is a full 64-character hash. Without it, stale or missing
publications return 409. A historical generation requires a matching completion
receipt and verified file checksums. Historical effective receipts alone do not
identify a compatible parsed parent, so the comparison is omitted in that case.
Page layouts and PDFs come from the available source documents. Semantic overlays
require matching layout geometry. The Explorer never edits published artifacts. Manual gap review is saved in the lot's `integration/manual_page_reviews.json`; manual period entry also uses the existing backend revision service.

For lists, use view=to-review, source=review (AI ambiguous, unresolved, skipped
or global_conflict), ai (also protected), gap (reviewable OPEN gaps), page
(review_required) or all. Counts represent signals, not necessarily distinct
underlying errors. Additional filters are employee, name, kind, min and zero=1.
Lists use offset and limit (default 40, maximum 100). Use focus and number to center
the list on a page, or doc and page for the detail. The response includes the
generation. The client pins the detail to the list generation for that request.
Page navigation and reload resolve the active generation unless explicitly pinned.

### Revisione manuale delle lacune

In Effective (generazione attiva), la checkbox **Revisionata manualmente** chiude solo i gap OPEN esatti presenti al momento della revisione. Rimuovendola si riaprono soltanto quelli chiusi manualmente; prove, entità, priorità e stati automatici rimangono invariati. Nuove lacune o evidenze modificate non vengono chiuse dalla decisione precedente. La lista dispone del filtro Revisione manuale e di un badge. La decisione è salvata immediatamente e applicata in Explorer senza ricalcolare il lotto o il gap summary. Per pubblicare le decisioni negli artefatti Effective, eseguire il merge del lotto alla fine della revisione; i riepiloghi e le consegne non sono aggiornati dal toggle. Le generazioni storiche sono di sola lettura. Il percorso rapido **Revisiona lacune** apre Effective filtrando le pagine ancora da revisionare. La checkbox salva senza ricaricare il browser; le frecce sinistra/destra navigano e R commuta la checkbox quando non si sta scrivendo in un campo. Se la pagina appena chiusa esce dal filtro, precedente/successiva restano disponibili. Il filtro manuale è anche nella barra laterale della pagina.

### Filtri di lacune e revisione AI

In **Filtri → Lacune e revisione**, apri **Tipo di lacuna** per selezionare singoli
motivi o gruppi interi. Una pagina compare se ha almeno uno dei tipi selezionati
e soddisfa gli altri filtri. I conteggi indicano pagine distinte. Le lacune
residue e le osservazioni AI hanno filtri separati dalla consegnabilità.

Su Effective, **Revisione AI** distingue pagine con revisione registrata,
completa, incompleta o assente nel risultato pubblicato. Una revisione completa
può avere zero osservazioni. Il filtro **Evidenze geometriche** usa il censimento
corrente e permette di distinguere possibili timbrature e qualificatori da
verificare.

### AI positions and effective quality

In the Explorer, green punches come from the parser and violet ones from AI.
Dashed edges indicate unverified positions. Reported PDF coordinates are transformed
to the displayed rotation only for matching layouts. They never replace a canonical
anchor in the saved document. Resolved gaps are hidden by default.

The Explorer displays published gaps only. A 409 response for an outdated
Effective publication may include X-Published-Generation. The UI uses the active publication and does not offer historical generation pinning. No simulation is performed.
The display priorities group clock evidence, conflicts and blocking dependencies
above ambiguous signals and missing punches without explicit clock evidence.
Graphical warnings are separate from semantic gap counts. Overlay filters do not
alter the review queue, reporting, pairing or delivery.

A leading undated exit in a movement list can show a link to the previous page
of the same document. This is a review suggestion only. No date or punch is
inserted by that suggestion.

### Orientamento delle pagine

Griglia, anteprima, lente e Inspector mostrano per impostazione predefinita
l'orientamento registrato dall'estrazione OCR. Se e' diverso dall'originale,
il controllo Originale/OCR permette il confronto. `/api/thumbnail` accetta
`orientation=ocr` (default) o `orientation=original` e restituisce
`X-OCR-Rotation-CCW`: un valore di 0, 90, 180, 270 oppure `unknown`.
La rotazione relativa e' applicata dopo l'orientamento PDF nativo; con
metadati non disponibili si mostra l'originale senza asserire la qualita'
dell'orientamento. Le coordinate operative rimangono nello spazio OCR anche
quando l'overlay e' visualizzato sull'immagine originale. Nessun PDF o
risultato OCR viene modificato da un cambio di visualizzazione.
