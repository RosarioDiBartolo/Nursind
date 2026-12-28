# Workspace SQLite — composizione per fonti (prima fase)

Il database operativo sperimentale è runs/.workspace.sqlite, sul disco locale
del backend. Non sincronizzarlo con Drive e non committarlo. Il parser continua
a produrre il contratto canonico corrente. Il Workspace importa una baseline
immutabile, con tabelle separate per pagine, entità Parsed, lacune Parsed e
fonti (storico, osservazioni AI per pagina, revisioni manuali). Le fonti possono
essere attivate/revocate senza cancellare i dati; ogni modifica registra una
revisione. Non esiste un Effective autorevole nel DB.

Il motore puro usa merge_documents, merge_ai_sources, le regole di gap
resolution e gli stessi contratti esistenti. La strategia di periodo manuale
aggiunge proposte effimere soltanto per righe con giorno documentato e segnali
orario/verso espliciti, attraverso la validazione preesistente. Le date AI
risolte sono ricalcolate dopo l'applicazione del periodo. Revocare il periodo
ricompone il documento dalla baseline. Il profilo di produzione aggiorna una
piccola proiezione SQL per pagina nella stessa transazione; il dettaglio
ricompone il solo documento, includendo le pagine adiacenti. Le anteprime con
fonti/strategie disabilitate non cambiano la proiezione di produzione.

## Pilota locale

Dalla radice del repository (il primo argomento lotto deve coincidere con
l'identificativo esposto da /api/lots; di norma include /artifacts):

    python src/scripts/workspace.py init
    python src/scripts/workspace.py import-lot "Blocco 2-input/BENEVENTO/artifacts" "runs/Blocco 2-input/BENEVENTO/artifacts"
    python src/scripts/workspace.py pages "Blocco 2-input/BENEVENTO/artifacts" --missing-period
    python src/scripts/workspace.py compare "Blocco 2-input/BENEVENTO/artifacts"

Non modificare più lo storico JSON di un lotto pilota tramite vecchi endpoint
o comandi di ingest/merge: il Workspace non riscrive né sincronizza i file
storici. Il vecchio Explorer e le vecchie consegne continuano a rappresentare
le pubblicazioni su disco; non sono l'output del Workspace. Il backend rifiuta
le vecchie mutazioni HTTP per i lotti importati. Non eliminare gli artefatti
storici. Non reimportare una baseline in un lotto già importato: la migrazione
a una nuova baseline richiede un successivo contratto di riallineamento.

    python src/scripts/workspace.py period LOT PAGE_REF 2020-11
    python src/scripts/workspace.py sources LOT
    python src/scripts/workspace.py revoke LOT SOURCE_ID
    python src/scripts/workspace.py activate LOT SOURCE_ID
    python src/scripts/workspace.py compose LOT --no-adjacent
    python src/scripts/workspace.py compose LOT --no-manual
    python src/scripts/workspace.py compose LOT --disable-source SOURCE_ID
    python src/scripts/workspace.py integrate LOT observations.json --package review.zip --run "runs/Blocco 2-input" --assignment BENEVENTO
    python src/scripts/workspace.py activate LOT SOURCE_ID --replace

L'import AI usa il routing autorizzato del pacchetto esistente; una lettura
alternativa della stessa pagina viene salvata inattiva e può essere attivata
sostituendo esplicitamente quella precedente. Attualmente la granularità AI
è la lettura di una pagina, non la singola osservazione; le integrazioni
storiche sono individuali. L'API usa la revisione ottimistica per evitare
modifiche su schermate obsolete. La proiezione è ricostruibile con
workspace.py refresh LOT quando cambia la versione delle politiche.

## Limiti

Prima fase: non sostituisce ancora il generatore delle consegne, i conteggi
dei turni, l'import automatico a ogni parsing, i profili persistenti o
l'editing arbitrario delle timbrature. Il contratto Parsed è quello esistente,
compresi i candidati nei gap; nessun OCR o parsing viene ripetuto. Non esiste
ancora una migrazione automatica di baseline o una rimozione delle generations.
I test isolati si eseguono con pytest tests/test_workspace.py
tests/test_manual_period.py tests/test_ai_review_apply.py.


## Original Explorer migration

Imported lots open the existing Explorer table and PDF overlay/detail view by
default. The API composes page details from SQLite, and materializes disposable
list rows per changed document. Original AI inputs are immutable. Human period,
row date and event corrections/exclusions are independent sources and can be
revoked. Named experimental profiles are saved separately; they change the page
preview, not the production selection or delivery.

After updating an existing database, run `python src/scripts/workspace.py refresh LOT`
once. `sync LOT` advances the imported Parsed baseline; the parser calls this
automatically after publishing a new generation for a registered lot. Sources
whose page revision/digest changed are retained in detached_sources, not applied
to unrelated evidence. Inspect their metadata with `detached LOT`. Re-admission
requires explicit validation of the new source; do not copy old revisions.

When a legacy standalone block database coexists with the runs-wide
Workspace, automatic parser synchronization prefers the outermost registered
database. The nested copy is not removed or silently synchronized.

`delivery LOT` creates a new revision-stamped delivery directly from a pinned
production composition. `counts LOT` runs the same counting services without
publishing. The current delivery inventory and configured counting question
remain prerequisites. A lot belonging to a multi-lot delivery group is clearly
marked partial; cross-lot employee histories are not included. No Effective or
Filtered publication is required. Counts use the incremental READY projection and the existing disposable employee pairing cache. The button recalculates only changed employee histories; results are pinned to the returned database revision, not pushed automatically.

For local and remote use together, the server infers private proxy configuration
from NURSIND_BACKEND_TOKEN when no explicit NURSIND_AUTH_MODE is set.
The loopback-only Vite dev server forwards this token server-side from the
backend .env; never put the token in VITE_* variables. Keep the remote Worker
protected. Employee source documents must not be exposed through an anonymous
public tunnel. Local-only development works without authentication, with ngrok
stopped.

For the no-browser-login development option set the Worker runtime
NURSIND_ALLOWED_CLIENT_IPS to the exact trusted public IP(s), and the same
NURSIND_BACKEND_TOKEN in Worker secrets and the local backend .env.
No explicit mode is required. Do not remove Cloudflare Access until the
allowlist has been tested from an unapproved network. Public operational
access without a network or identity restriction is intentionally not enabled.


## Incremental Workspace maintenance

Use the installed CLI from the repository root (or replace
`nursind workspace` with `python src/scripts/workspace.py`).

```powershell
nursind workspace status --block "Blocco 2-input"
nursind workspace update --block "Blocco 2-input" --dry-run
nursind workspace update --block "Blocco 2-input" --workers 4
nursind workspace refresh --block "Blocco 2-input" --lot CALTANISSETTA --workers 4
nursind workspace inspect --block "Blocco 2-input"
```

Omit the scope to operate on all discoverable and registered lots. Use
`--lot` with an exact registered path or an unambiguous lot name.
`update` imports missing lots, syncs a newer Parsed generation, refreshes
stale projections and skips current lots. `import` only imports new lots;
`refresh` uses only registered SQLite sources; `sync` checks Parsed for
a newer generation. `--force` rebuilds all documents in the selected
managed lots for refresh/update; `--workers 1` uses the sequential path.
The older `import-block "Blocco 2-input"` command is an alias for update
and retains the same positional block syntax. Bulk commands now print a
readable table by default; use `--json` for automation.

The status and dry-run commands do not initialize or change the database.
They inspect manifest identities and document checkpoints. An actual sync
validates the new Parsed under the parser lease. Missing or pending Parsed
and partial failures are identified in the plan/report; refresh can still
operate on registered sources without reading external Parsed. Import,
sync and refresh preserve original sources and never run OCR, parsing or
delivery.

Composition and projection versions are separate. A document fingerprint
includes its canonical Parsed digest and the ordered IDs of its active
sources. Unchanged documents are skipped. A projection-only policy change
can reuse the compressed composed pages; a composition change replays the
sources. Sync reads only new/changed canonical documents and retains
unchanged projections. Invalidated sources are quarantined using the
existing page revision/source digest contract.

Bulk processing runs pure document composition and projection tasks in a
bounded process pool (default up to four workers). The coordinating process
is the only SQLite writer. A document includes all its pages, preserving
adjacent-date and period recovery. Full diagnostic reports are generated
only when explicitly composing or delivering; production projections retain
the same events and operational gap selection. Parsed list projections are
not rebuilt when only sources change. Every successful interactive edit
updates the same per-document checkpoint.

A lot is published in a single transaction. Successful lots remain
committed on failure/interruption, and the next update skips them. An
interrupted lot rolls back completely; there is not yet a persistent staging
checkpoint for resuming midway through that lot. Stop the backend during
large maintenance if possible to avoid competing writers.

Logs and progress use stderr. The default CLI reports lot action, documents
processed, heartbeat with measured progress, elapsed time, events and
recovery pages. `--verbose` exposes coordinator detail; `--debug` includes
exception details; `--quiet` suppresses routine logs. A detailed JSON report
is stored under `runs/.workspace-reports/` (or `--report PATH`), with
import read/registration times, cumulative worker composition/projection
seconds, coordinator read/write seconds and wall time. Parallel worker sums
are not wall-clock durations. Success, partial success and failure are
distinguished; partial/failure return a nonzero exit code. The report
contains local lot metadata and must not be published.

Production page detail is cached as compressed, disposable per-page
projections in SQLite; block totals use the same operational selection
and extraction-error inventory. The cache and checkpoints are derived,
not integration sources. The first update after installing these changes
must build checkpoints for existing lots once. No original data or source
migration is required.

## Unified AI profile setting

Explorer and Workspace page APIs expose a single AI integration switch. It
controls both direct observations (observations.v2) and historical AI
integrations. Manual integrations and recovery strategies remain separate.
The original source contracts, records, activation states and reconciliation
engines are unchanged; production cache identities are unaffected.

Named profiles now store four settings: ai, manual, adjacent_recovery and
period_recovery. Previously saved split AI profiles and old preview links
are interpreted conservatively: if either AI switch was off, the unified
switch is off. Loading them does not rewrite source data or saved profiles.
The CLI's existing --no-ai already disables both contracts.


### Recovery strategy filters

The operational page list supports strategy=any, adjacent or period_recovery.
Membership is derived from actual READY events, not from unresolved candidates
or confirmations of pre-existing events. Adjacent recovery uses the recorded
adjacent_movements/adjacent_page_movements date evidence; period/date recovery
uses the derived manual-period/row-date proposals. A subsequent explicit
manual date correction supersedes the inferred date attribution. These are
the two optional Workspace recovery strategies, not all calendar heuristics
of the AI engine. Strategy counts and detail item tags are presentation data;
visibility filters never change integrations or the delivery. Refresh the
Workspace projections once after upgrading to v4.


### Manual page classification and residual delivery work

For imported lots, `POST /api/workspace/page-state` accepts lot, ref,
revision, state and optional reason. The operator chooses AUTO or a functional
state (READY, REVIEW_REQUIRED, BLOCKED, EXCLUDED, CLOSED_WITH_LIMITATIONS).
Historical documentary classifications remain readable.
The decision is an immutable manual source in the existing review source
table, not a change to Parsed or the raw AI reading. AUTO revokes the active
page decision (including a legacy acknowledgement if present); selecting
a new classification supersedes it, retaining all prior records. Disabling
manual integrations in a preview removes the classification.

Classification is applied after integration and recovery. Closed states
acknowledge the exact composed evidence inspected, close the remaining open
semantic gaps and dismiss unrepresented AI observations from operational
work (raw coverage is preserved for audit). READY requires no operational gaps;
EXCLUDED requires no READY punches. CLOSED_WITH_LIMITATIONS acknowledges
remaining gaps against the exact evidence. BLOCKED requires a technical blocker.
No classification deletes or excludes a READY punch. New or changed evidence
invalidates a closed decision until the operator explicitly confirms it again.
Open classifications remain in the operational queue. Extraction failures
and source mismatches cannot be waived with a page classification.

The same page_selection result drives SQLite page-list/block projections,
page detail delivery selection and the generated delivery gap report.
The raw AI coverage statistics still describe the original reading; operational
AI missing counts exclude manually dismissed occurrences. Old checkbox reviews
are retained without guessing a page type. Refresh projections once after
upgrading; no schema migration, OCR or parsing is needed.


## Delivery groups: stable local output and explicit Drive publication

```powershell
nursind workspace update --block "Blocco 2-input"
nursind delivery status --block "Blocco 2-input"
nursind delivery generate --block "Blocco 2-input" --workers 4
nursind delivery generate --block "Blocco 2-input" --lot COSENZA
```

Delivery uses the complete group declared in the lot manifests / the existing delivery
inventory. COSENZA's three lots are counted together with a shared employee
history. A group is blocked if any member is missing or outdated in Workspace,
or a newer Parsed generation is pending synchronization. A failed group
does not overwrite its previous delivery and does not prevent other groups
from being generated. No legacy Effective or Filtered publication is read.
Legacy external date/duplicate correction files are deliberately not replayed;
the equivalent corrections must be recorded as Workspace sources. All active
AI and manual sources are included, never experimental preview profiles.

The local destination is `runs/<block>/Consegna-v2/<group>`. Each complete group
is generated from one SQLite read snapshot. The generator verifies READY
event identities and residual delivery-file/page counts and reasons against
Explorer's production projections before counting or replacing output.
The existing midnight filter and shift counting rules are unchanged. The
employee-level cache is scoped to the complete group; unchanged histories
are reused. An unchanged group with verified output checksums is skipped.
Unchanged counts and gap PDFs/XLSX retain their previous bytes when their
visible inputs and generator version match. Other reports may be regenerated.
The manifest records the group-specific source identity, generator policy,
question and output digests. Changes in other groups do not make it stale.
An edit during generation leaves a coherent older snapshot marked outdated.
Duplicate source file IDs across lots are blocked rather than double counted.

Local publication stages files first, preserves non-managed files, and
retains the preceding local group in `.delivery-state/<group>/previous`.
A rename interruption is recoverable on the next generation; the two directory
renames are not a single filesystem transaction. A pending question produces
coverage/gap reports without final conteggi files.

Configure the real Drive delivery folder ID once per block:

```powershell
nursind delivery bind --block "Blocco 2-input" --drive-folder "<folder-id>"
nursind delivery status --block "Blocco 2-input"
nursind delivery publish --block "Blocco 2-input" --lot CALTANISSETTA --adopt-existing
nursind delivery update --block "Blocco 2-input"
```

Binding reads folder metadata with the existing read-only Drive credential and
records the block/group folder IDs in the local block's `delivery.json`.
Use `--no-discover` for offline binding; individual group links are then
available after publication or a subsequent bind with discovery.
The first publish may need `--adopt-existing` after inspecting existing
remote files. The write credential is separate from the scanner credential,
using token_delivery.json (override NURSIND_DELIVERY_GOOGLE_TOKEN_PATH)
and the Drive write scope. The OAuth flow needs an account that can edit
the existing delivery files. Do not commit credentials or runtime manifests.

The publisher checks names, IDs, remote checksums and local checksums before
uploading; changed managed binary files are updated in place, unchanged
files are skipped, and non-managed files are untouched. It journals each
upload, reserves a Drive ID before creating a new file, and verifies all
remote checksums before marking publication complete. The manifest is uploaded
last. External remote changes, duplicate names, removed managed files, and
obsolete count files in a suspended group require operator intervention.
There is no multi-file Drive transaction or atomic remote compare-and-swap;
do not edit managed files concurrently with publication. A partial upload
can be resumed. Status reports the last recorded publication, not a live
remote integrity check. Re-running publish verifies remote state again.

Explorer exposes read-only local delivery status and block/group links.
Generation, counts and Drive publication are operated from the CLI.
The existing local-generation API remains available, but has no browser
button; there is no remote Drive publication endpoint. Generation and publication
never run automatically after manual review. Use --dry-run, --json,
--verbose, or --quiet; local operation reports are stored in .delivery-state.

## Explorer · autorità e accesso

Il [contratto di stato](workspace_page_state.md) governa filtri, conteggi e coda. La consultazione dello storico e delle diagnostiche è disponibile anche per le pagine protette nei blocchi supportati. Il recupero richiede Effective corrente, profilo ordinario e idoneità esplicita. Una proposta richiede ancora verifica prima della pubblicazione. L’applicazione ricontrolla revisione, fonti, identità e idoneità. Le prove e le revisioni accettate restano nelle generazioni originarie.

### Coordinate e identità in Explorer

La pagina fisica è identificata dall’impronta del PDF e dal numero di pagina. Il layout è identificato dalla sua impronta. Un indice di token vale solo nel layout di origine. Gli ancoraggi normalizzati hanno origine in alto a sinistra. Il canvas usa i bordi dei pixel del layout. Per mostrare il PDF originale si inverte la rotazione OCR applicata dopo quella nativa.

Il campo `frame_status` distingue `verified`, `unknown`, `mismatch` e `unsupported`. L’overlay richiede sorgente e layout corrispondenti, dimensioni positive finite e rotazione esplicita di 0, 90, 180 o 270 gradi. Un raddrizzamento aggiuntivo richiede una trasformazione supportata. Lo storico verifica inoltre lavoro, pagina, passaggio e versione delle prove. Le immagini dello storico sono richieste con entrambe le impronte. Le prove non allineate rimangono consultabili nello schema.
