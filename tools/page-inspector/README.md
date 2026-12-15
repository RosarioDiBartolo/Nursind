# Page evidence and inspector

Experimental branch. Existing event CSV columns are unchanged. Extra columns in
pages.csv describe relevance and independent evidence coverage, not measured
ground-truth recall. Never equate the old rows-with-events ratio with accuracy.

## Review rules

- NON_ATTENDANCE: strong administrative/prose evidence without attendance,
  clock, row or table signals; extraction failures are never excluded.
- EMPTY_VALID: all detected daily rows matched and all carry absence evidence.
- COMPLETE: all detected punch evidence and output events correspond; no
  unresolved clock signals. This does not certify the underlying OCR.
- PARTIAL / UNRECOGNIZED: preserve usable events and queue unresolved pages.
- EXTRACTION_ERROR: keep in review even if no text is available.

The generic attendance profile requires a printed attendance period, consistent
weekdays, three supported daily rows, and either explicit directions or
numbered entry/exit columns. A page-level fallback is attempted only when the
primary document parser has no rows, with positive unambiguous routing and
independent support for the proposed events. Existing recognized rows are not
replaced or unioned automatically.

## Artifacts

Run the existing extract_events step on the canonical document manifests.
The output includes:

- events.csv: unchanged event contract;
- pages.csv: quality_state, attendance_relevance, review_required,
  row_coverage, punch_coverage, direction_coverage, date_coverage, event_support,
  candidate_punches, unmatched_punches, uncertain_signals, quality_reasons;
- page_evidence.jsonl: per-page source anchors, recognized rows, printed
  column headers, parser event trace, and unresolved evidence;
- unresolved_evidence.csv: individual candidate gaps;
- review_queue.csv: pages selected for review.

Use review_queue.csv as the work list; a whole document is excluded only if
all its pages are NON_ATTENDANCE. For isolated replay of only documents referenced in the review queue, run:

    python src/scripts/tools/replay_review.py --lot <artifact-root> --out <proposal-dir>

Replay retains the full document context but exports only selected pages as
proposals. It never automatically merges into operational events. Existing
lot-level resume still works; after accepting changes, rerun affected stages.

## Local inspector

From the repository root:

    .\.venv\Scripts\python.exe src\scripts\serve.py --runs runs

In a second terminal:

    cd tools/page-inspector
    npm install
    npm run dev

Open http://localhost:5173. The server and Vite listen on loopback only.
No PDF or operational output should be committed to Git. The default mode is local only. Remote access requires explicit Cloudflare Access configuration; see ../../docs/backend_deploy.md.

Saving a page classification, event revision or revocation only appends the
decision to history. It does not publish the whole lot. The editor displays
an unpublished page preview so you can keep reviewing and save several changes.
Choose **Aggiorna risultati del lotto** once you want to apply the saved changes
together. This explicit action performs the global merge and integrity checks;
counts and delivery still require their downstream stages. Alternatively run
`src/scripts/merge_integrations.py --run <run> --lot <lot>`.
Entity acceptance retains its global conflict preflight, without publishing.

The API discovers canonical documents across the runs directory, including
lots not yet parsed. Search by document/employee and filter by page quality.
Select an individual page; toggle words, lines, available tables and cells,
events, parser trace, headers, candidate rows, and unresolved evidence. Estimated table/cell bands
are drawn in separate layers, only when supported by printed headers and rows.
The right pane shows source metadata and individual events. When original
PDF is unavailable, the viewer reconstructs text from layout. Select the
exact PDF manually, or follow the source link. Original local paths may
be served automatically. Bounding boxes from source word anchors are labelled
as reconstructed. Missing coordinates and missing table/cell extraction are
not fabricated. Dimension mismatch disables overlays; same-size but incorrect
PDFs and unusual rotations require manual verification.

## Validation

    python -m pytest tests/test_page_evidence.py
    python -m pytest
    cd tools/page-inspector
    npm run build

The thresholds and structural heuristics are initial conservative rules, not
calibrated probabilities. Native table detection, full strategy composition
for all legacy formats, automatic candidate-level retry/merge, OCR recovery, and
a representative annotated validation set remain follow-up work.


### Copiare riferimenti diagnostici

Clicca sui box dei livelli attivi o sugli eventi nella lista per aggiungerli alla selezione; clicca nuovamente per rimuoverli. La selezione rimane disponibile durante la navigazione tra pagine, documenti e lotti. Premi **Copia riferimenti** per copiare un JSON contenente lotto, percorso/ID dell'artefatto, pagina, livello, ancoraggi sorgente (quando disponibili), bounding box e dettaglio dell'elemento. Gli ID overlay sono locali alla pagina; non sostituiscono gli ancoraggi del documento. Il pulsante **Svuota** azzera la selezione. Incolla il JSON nella conversazione insieme alla descrizione del problema; verifica prima che non contenga dati personali non necessari.

## Live refresh

The viewer checks the selected lot's artifact revision every three seconds. The
server keys its bounded caches by artifact metadata, so unchanged lots are not
reparsed. During the publication journal window it returns a retryable response;
the viewer keeps the previous page. The refresh button also reloads the lot.
Document, page, zoom and layers remain selected where still available; old
overlay selections for the updated lot are discarded because their IDs may have
changed. No restart is required after subsequent Extract Events runs.

## Inspector UI (Animate UI)

After pulling the redesign, run `npm install` and `npm run build` in this directory, then restart Vite and the Python API. React 19, Animate UI v2, Radix UI, Motion and Tailwind 4 are used by the interface. Annotations are persisted in the backend state directory in `local-annotations.json` (ignored by Git because references may contain personnel data). Existing references and parser artifacts are unchanged. Notes retain their original parser fingerprint; markers are only shown when the fingerprint still matches. The copy action exports JSON containing the original reference and note.

### Remote source PDFs

When opening PDF or split mode, the API downloads the source by the document's canonical Drive file ID (including ZIP member identity), using the existing pipeline OAuth credentials. Verified PDFs are cached in the backend state directory in `.pdf-cache/` (ignored by Git). If `extraction.source_sha256` exists, the downloaded bytes must match it; legacy documents without the hash are identified by Drive ID but not byte-verified. Local reconstruction and manual PDF upload remain available if Drive is unavailable. Restart the API after updating.

## Canonical parser source

For adopted V2 lots the server reads pages and events from the current `parsed` generation, diagnostics from its document JSON, and parser provenance from the generation's source receipt. The evidence view is a visualization of that canonical data, not a second parser publication. An interrupted or stale generation is never substituted silently with raw V1 events.

## Explorer

From the repository root, start the API and Vite in separate terminals.

```powershell
.venv\Scripts\python.exe src/scripts/serve.py --runs runs
npm --prefix tools/page-inspector run dev
```

Open `/runs` on Vite. Existing routes `/` and `/inspector.html` remain available.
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
require matching layout geometry. The Explorer never edits published artifacts. The only write is an explicit manual gap review, saved in the lot's `integration/manual_page_reviews.json`.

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

### AI positions and effective quality

In the Explorer, green punches come from the parser and violet ones from AI.
Dashed edges indicate unverified positions. Reported PDF coordinates are transformed
to the displayed rotation only for matching layouts. They never replace a canonical
anchor in the saved document. Resolved gaps are hidden by default.

The Explorer displays published gaps only. A 409 response for an outdated
Effective publication may include X-Published-Generation. The reader can explicitly
pin this generation for historical inspection. No simulation is performed.
The display priorities group clock evidence, conflicts and blocking dependencies
above ambiguous signals and missing punches without explicit clock evidence.
Graphical warnings are separate from semantic gap counts. Overlay filters do not
alter the review queue, reporting, pairing or delivery.

A leading undated exit in a movement list can show a link to the previous page
of the same document. This is a review suggestion only. No date or punch is
inserted by that suggestion.
