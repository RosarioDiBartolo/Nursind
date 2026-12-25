# Missing daily rows — independent diagnostics and targeted recovery

A complete count of detected clocks is not proof of complete daily-row
coverage. The first operational detector is deliberately conservative: one
verified printed monthly period, a near-complete observed calendar grid with
first/last day, stable weekday/date anchors and compatible geometric pitch,
plus an explicit punch table. It abstains on sparse movement lists, partial
months, ambiguous layouts and existing represented row geometry. The missing
interior band is a hypothesis, never proof that a document contains a punch.

Each canonical `missing_daily_row` gap carries the expected date, normalized
upright-layout bbox, source/layout identity and calendar witnesses. The
Inspector draws a dashed amber hypothesis (rotated consistently with OCR or
original view). `parser_missing_daily_row` denotes independently readable day
and weekday in the OCR band; `suspected_missing_daily_row` does not assume OCR
failure from an empty token band. The regional OCR report can add visual
reading evidence but does not publish changes to the frozen layout.

## Operational CLI

From the repository root, after refreshing the Workspace for the current
policy (not while the previous backend is still serving it):

```powershell
.venv\Scripts\python.exe src\scripts\recover_missing_rows.py --run "runs/Blocco 1" --lot Grosseto --recover --out "runs/Blocco 1/diagnostics/missing-row-preview.json"
.venv\Scripts\python.exe src\scripts\recover_missing_rows.py --run "runs/Blocco 1" --lot Grosseto --recover --apply --out "runs/Blocco 1/diagnostics/missing-row-apply.json"
```

Without `--apply` the command only writes the diagnostic report; it may be
run against the prior policy in read-only mode. Repeat `--ref` for exact page
identities. `--apply` admits only candidate/verified recovery sources and
recomposes just their documents; it never replaces Parsed, native OCR, or
AI source payloads. `--recover` can automatically materialize an explicitly
anchored date+weekday and complete E/U observations from frozen OCR only;
never invent absent values or overwrite human corrections. Repeated apply is
idempotent. Resume an interrupted report with the same options and `--resume`;
exact scope and last Workspace revision must still match. If they do not,
run again with a new report; already accepted sources are reused.

Optional regional OCR is separate from publication and requires exact page
references, at most 20, and a bounded budget:

```powershell
.venv\Scripts\python.exe src\scripts\recover_missing_rows.py --run "runs/Blocco 1" --ref "EXACT_PAGE_REF" --regional-ocr --regional-limit 5 --regional-timeout 30 --out "runs/Blocco 1/diagnostics/missing-row-regional-preview.json"
```

It checks the cached PDF SHA, exact physical page, crop geometry and rotation;
uses the local bounded OCR engine and produces a proposal containing clock
and date evidence with confidence and crop identity. This **evidence-only**
mode cannot be combined with `--apply` or `--resume`; regional readings have
not yet been validated sufficiently for automatic materialization. No paid
AI, whole-page OCR run or automatic publication is implicit.

## Manual Inspector

Select an OPEN row gap (not the whole page). Mark the row absent, present but
empty, or reconstructed, specifying the verified date and E/U clocks for a
reconstruction. The operator may explicitly confirm or adjust the proposed
bbox. The selected decision is stored as a separate manual source and can be
revoked; other source versions remain immutable. The default composition
preserves manual event edits above automatic row recovery. The legacy page
review checkbox and AI page completion cannot settle an unresolved row.
The row, associated date and events, READY projection, coverage and delivery
eligibility change atomically. Published delivery and shift files are snapshots
and require explicit regeneration. Daily-row counts describe an estimated
dense calendar, not a calibrated probability or verified ground truth.

## Validation and rollout

Synthetic regression includes real canonical fixtures, positive/negative row
layout, sparse lists, false positives, exact OCR recovery, manual empty/absent
and reconstruction, revoke, duplicate/safety checks and old source invariance.
A development fault-injection replay detected 43/70 deliberately removed rows
in otherwise dense real-page layouts; this is not measured natural recall.
The read-only Grosseto scan (545 pages, 25 December) found zero candidates
under this strict gate; that is not proof of no missing rows. Improve recall
with independent visual and geometric references before expanding admission.

This policy change has an explicit exact-predecessor compatibility migration:
unchanged document identities without new missing-row sources are reused;
unknown/mismatched policy checkpoints follow the normal recomposition path.
No database reset or OCR/AI rerun is necessary to activate the feature.
