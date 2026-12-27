# Pipeline Audit & Evaluation

Read-only diagnostic layer, separate from Extract/Parse/Composition and
delivery. The audit never creates new gold, re-reads OCR, modifies review
sources, applies a parser result, closes a canonical gap or certifies READY.

## Dataset registry

A dataset is a sealed Astra manifest, its frozen baseline and verified
adjudicated gold packet. The consumer requires identical revision, manifest
and baseline identities, and verifies all selected source/document/alias
clusters are disjoint across datasets. Missing labels are unknown, not
negatives; source/frame limits remain HOLD. Existing gold is now
**DEVELOPMENT_EXPOSED** and may be used for regression and historical
evaluation, never as a new independent holdout. The separate exposure packet
can be passed to the existing holdout exclusion inventory. The original READY
random-source/page sample (299), stratified challenge (100) and enriched
challenge supplement (80) are separate strata. Counts are not extrapolated to
the 72,590-page population and no prevalence estimate is emitted.

The audit uses the exact frozen Parsed/Effective event multiset, preserving
duplicate occurrences and explicitly verified midnight markers. On an exact
replay receipt, it verifies the original/detail/candidate/source set and
literal deltas. Replay v2's raw pre-serialization `semantic_changed_ids` can
inflate positional differences because Python tuples/lists compare unequal;
the audit recomputes that field from persisted JSON, records discrepancy and
requires all other raw delta identity/literal fields and the entire Effective
delta to agree. Original producer bytes/receipts are unchanged.

Each occurrence gets one primary mechanism only on positive evidence:

- `FROZEN_PARSE_RECOVERABLE`: a gold missing Parsed occurrence is represented
  by the parser replay on the same frozen OCR; this establishes semantic
  recoverability, not the exact code-level bug or physical anchor.
- `EFFECTIVE_REPRESENTATION_LOSS`: gold occurrence is in Parsed but missing from
  Effective; examine integration/composition without discarding accepted sources.
- `OCR_NO_TOKEN_AT_PRINTED_OCCURRENCE`: unique independently annotated physical
  occurrence with source SHA and exact right-angle layout frame; no valid OCR
  word box intersects it. Invalid geometry or partial duplicate attribution
  cannot establish absence.
- `UNRESOLVED_OCR_OR_PARSE`, `UNRESOLVED_EXTRA_OR_WRONG_OCCURRENCE`:
  confirmed semantic difference without proven mechanism. Partial/unreadable
  labels never prove extras.
- `SOURCE_PROOF_UNAVAILABLE`: historical difference only, HOLD.

False READY, explicitly open gap, detected candidate, pending diagnostic and
replay gains/losses are consequences/observations, not causation. The
executable signature catalog consumes only exact existing producer fields:
visual no-token, multi-group/partial overlap, unaccounted clock/uncertain
lane, geometry expected/qualified punch, missing-row/low-confidence canonical
gap, replay occurrence delta and explicit OPEN obligations. Unbound structural
inventory is HOLD. Candidate counts and page-overlap with a gold defect are
hypotheses, not confirmed global impact. Backlog entries retain independently
confirmed mechanisms/differences, potential signature scope, and proposal-only
next steps. No broad replay/OCR fix is inferred from a signature alone.

## CLI and output

Run from the repository root with the local venv, one writer to the audit
journal at a time. Current revision 3505 example (no OCR):

```powershell
$base='runs/diagnostics/astra-coverage-acceptance-20261227'; .venv\Scripts\python.exe src/scripts/pipeline_audit.py --revision 3505 --dataset "$base/freeze-v2/manifest.json" "$base/freeze-v2/baseline-sealed.json" "$base/freeze-v2/visual-gold-adjudicated-consensus-v2.json" --dataset "$base/freeze-supplement-v1/manifest.json" "$base/freeze-supplement-v1/baseline-sealed.json" "$base/freeze-supplement-v1/visual-gold-adjudicated.json" --visual runs/diagnostics/visual-coverage-v1-rev3505/all.sqlite --replay runs/diagnostics/global-parser-replay/b1.sqlite --replay runs/diagnostics/global-parser-replay/b2.sqlite --geometry runs/.geometry-gaps.sqlite --out runs/diagnostics/pipeline-audit-v1-final-rev3505/audit.sqlite
```

This performs gold audit even when replay/visual producers are incomplete;
missing per-page receipts and obligations remain NOT_RUN. The existing
geometry census is used only when its revision and producer match. Repeating
the exact command reuses unchanged input identities; newly available
producer receipts update just the relevant derived page entries. The
consumer checks monotone upstream availability and refuses producer seal,
workspace revision, dataset or consumer policy changes (use a new isolated
output in those cases). A long operation uses bounded 50-page transaction
checkpoints and INFO heartbeats. `--json` emits the structured report;
default stdout is concise, `--verbose` adds debug logs.

After complete replay/visual/obligation producers, repeat the same command
with `--scope global --obligations runs/diagnostics/coverage-obligations-v1/full.sqlite`
to append unlabeled candidate inventory for the full Workspace. The existing
gold records remain separate in the same journal. Incremental diagnostic-only
inventory can use `--scope global --block "Blocco 2-input" --allow-partial --limit 50`
with incomplete producer journals; a complete block replay also permits
explicit unbounded partial census of only that block. Do not equate processed
candidate pages with complete or correct pages. Full unrestricted global
census requires exact completed producer scopes; the audit does not start
these producers.

Artifacts (all inside the diagnostic output directory):

- `audit.sqlite`: metadata and immutable dataset/exposure registry;
  `pages` source-bound derived page summaries keyed by lot/ref, `findings`
  keyed by stable finding ID, `signatures` keyed by lot/ref/signature and
  `review_exports` keyed by lot/ref. Each page contains the exact input seal,
  upstream states, consequences, and optional gold scores. Updates replace
  only the derived page projection, not any original producer/source.
- `audit-report.json`, `audit-report.md`: latest report, cohort counts,
  producer availability, signatures, independent confirmed impact, potential
  scope and fix/selective-plan backlog. Versioned reports retained under
  `reports/<audit-id>.json`.
- `regression-cases.json`: exact source/layout/case IDs, literal occurrences,
  positive/unknown mechanism evidence and regression guard (do not duplicate or
  lose verified occurrences); development-exposed, separate from new holdout.
- `dataset-exposure.json`: all seen document/source/reference identities for
  future holdout exclusion.
- `review-proposals.json`: complete independent reference manifest and, only
  if eligible, payloads using the existing `nursind.observations.v2` schema
  validated by the same current canonical contract. No package authorization.

## Revision-review proposal gate

The review manifest records complete readable or confirmed nonattendance
independent references separately from ambiguous/HOLD labels. Schema-valid
proposal authoring is conservative: full verified source/layout frame,
current parser page revision, genuinely REVIEW_REQUIRED (normal package
eligibility), complete positive unique localized event list, no ambiguous
midnight markers, no prior active or inactive review/integration source,
no existing Parsed, Effective or unresolved event and no conflicting extra.
A partial list is never presented as a completed review. Fully represented
pages require no duplicate source. Mixed pages require a separately guarded
deduplication/recomposition simulation and exact frame; they remain
evidence-only. READY needs a separate review authorization and cannot be
silently imported. The schema check is in memory; no staging, activation,
package generation, Composition or operational file writes occur.

The audit and registry are designed to live independently of production
composition; neither benchmark truth nor proposal states can influence
delivery automatically. A later authorized fix must preserve source IDs,
independently verified occurrences and history; compare repaired pages and
a source-disjoint new holdout before admission.

## Actual MVP run (rev 3505)

The finalized-policy gold run scored **479/479** exact source-bound labels in
95.7 seconds while other producers remained in progress. Cohorts remained
separate. Existing Effective omissions were 13 (299 READY random), 13 (100
stratified challenge), and 141 (80 enriched challenge), totaling 167 known
printed occurrences; confirmed extras were 1, 13 and 8. Five random READY
pages had independently verified defects. These are historical exposed
samples, not a population estimate. Replay was available on 401/479 cases;
its score denominators differ from baseline, so compare paired improvement/
loss consequences per case, not unmatched aggregate counts. Visual receipts
were available on 152/479, obligations not run on this snapshot.

915 occurrence-level regression findings are **not 915 independent bugs**:
876 unresolved OCR/parser differences (710 already represented by Effective),
two verified no-OCR-token mechanisms (one still missing Effective), and 37
unresolved extra/incorrect occurrence differences. 317 raw replay
semantic-change round-trip discrepancies were explicitly recorded. No global
cause is confirmed merely from a candidate signature.

The review manifest contains 465 complete reference labels and 14 incomplete
or uncertain. Zero payloads passed the current conservative schema/authorization
gate: 335 already represented, 116 existing review/integration sources,
9 mixed existing occurrences (all without verified layout frame in this
sample), 4 conflicting existing extras, and one READY page requiring guarded
review authorization. Evidence is retained; no pretend import or duplicate
observation source is emitted.

The bounded B2 global pilot selected 100 exact pages on its completed replay:
99 unlabeled potential-only pages appended, one existing gold page reused,
6.5s. No positive signature on those 99 pages, **not proof** of completeness
(visual and obligations still pending). The identical command resumed with
100/100 reused, 5.1s, zero duplicate entries. The final isolated journal has
578 pages (479 gold +99 unlabeled), 915 findings, 774 signature records,
479 review exports, 2 datasets and 479 unique source/document exposure
clusters. SQLite integrity check OK, no foreign key errors, live Workspace
still revision 3505. Full B2 partial census is supported only with explicit
block/partial and completed B2 replay; it was not started. Prefer the global
full census when all producers finish, to avoid contention and repeated reads.

Latest diagnostic report: `runs/diagnostics/pipeline-audit-v1-final-rev3505/audit-report.json`.
