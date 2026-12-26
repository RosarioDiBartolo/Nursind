# D12 independent expected-punch / Effective coverage shadow gate

## Decision

Do not enable the detector as automatic parser gaps yet. Its proposed patch directly extends `evidence["uncertain"]` and creates OCR gaps in `core.semantic.ocr_gaps`; that changes operational cover/review despite "shadow" terminology. Keep detection and Effective comparison as read-only sidecar until admission metrics satisfy the gate. The parser sees Parsed only; AI/manual coverage needs the post-composition Effective boundary, not a second weaker parser rule.

Prototype `expected_punch_effective_filter.py` indexes the exact frozen page layout, source identity, daily rows/dates, active READY event anchors, and existing open gap anchors in one pass. Each candidate proves its word set belongs to its exact line, canonical bbox, and unique daily row/date. Exact same physical occurrence requires same-layout exact token set and canonical boxes (or an identical direct bbox), same daily row and printed date, unique READY event, no conflicting direction/clock hint or competing occupancy. A duplicate value elsewhere, unanchored historical AI, overlapping bbox, wrong row/date or unresolved event cannot establish coverage. Printed 24:00 is distinct from 00:00. Confident OCR is never exempt.

Dispositions:
- EXACT_PHYSICAL_COVERED: omit duplicated *candidate* only, not a previous gap; exact stable event/anchor receipt.
- HOLD_PHYSICAL_CONFLICT / HOLD_UNBOUND_ROW / HOLD_UNCERTAIN_DATE / HOLD_UNBOUND_LAYOUT: preserve suspicion, no new event; investigate evidence first.
- CORRELATED_EXISTING_RECOVERY: schedule the already owned exact ROI once, no new duplicate OCR and no gap closure.
- POSSIBLE_VALUE_ALREADY_REPRESENTED: value hint only, low-priority comparison; not coverage and not suppression.
- UNRESOLVED_NEW_CANDIDATE: independent geometry signal; HIGH/MEDIUM are strength of geometric context only, NOT calibrated probabilities or deliverability.

Targeted 464 pages /29 lots; 78 candidate pages, 388 candidates. On exact live rev3319, 0 exact physical duplicates, 88 exact ROI reuse, 35 possible tuple-only matches outside correlated ROI, 265 unresolved new (211 strong geometry,54 medium); 0.99 seconds for reading 78 candidate page details and classification. This cohort is not representative and does not establish accuracy. In 15 exploratory visual reads, 8 physically real clocks already had same unanchored Effective AI tuple, 4 non-punch, 2 unknown visually proven period, 1 exact missing clock (Ravenna). Three non-punch candidates removed by detector refinement; remaining non-punch and period-held examples still require work. Zero physical dedup on the sample is correct; do not convert the eight to artificially covered, nor send all eight blindly to paid review.

### Narrow recovery of unanchored AI

For candidate with plausible existing unanchored tuple (or unreadable OCR but independently readable ROI), use geometry-bound local crop, not full-page OCR; reread only if not already checkpointed. Compare literal date, hour, E/U to current exact source event IDs. Construct physical occurrence table for **all** equal tuples on the page/row, including other active Parser/AI/manual occurrences, and require a unique one-to-one assignment with explicit physical regions and complete row occupancy. A row containing 2 equal punches and 1 unanchored observation is unresolved, not covered. Same tuple alone is never a proof. Two agreeing OCR variants may prioritize, not authorize anchor mutation. Native exact glyph geometry or independent visual literal confirmation + complete assignment can support source-preserving geometry reassociation; retain original event ID/provenance and audit link, verify no new event or lost prior READY, else HOLD. Unknown month, direction, or clipped crop remains HOLD. No OCR performed here.

## Independent benchmark before enabling

Preregister a fixed seed/hash, actual source/layout/ref and workload strata, excluding M5 gold and previous targeted tuning pages. Two analyses:
1. Prevalence sample: 120 uniformly sampled pages (60 per block), stratified by native/scan and current functional state, including pages marked COMPLETE and detector-negative. Independent blinded full-page physical clock/date/E/U occurrence annotation, all ambiguities explicit. For nonattendance independently classify type; clipped/unreadable limit not negative. Calculate population-weighted omitted punches/page and missed-page rate, with page bootstrap confidence intervals.
2. Calibration sample: 120 unique pages from disjoint candidate strata, 30 each strong geometry new, medium new, existing ROI reuse, possible value-only (balance blocks and formats; sample all from rare stratum, record weights). Also draw matched detector-negative controls from same layout families, including no-token visible ink, to test blind spots. Independently annotate full physical row and nearby accounting/absence cells, exact printed date and direction where visible before showing predictions. Verify all candidate physical occurrence matches one-to-one, not set of tuples; count duplicates and qualifiers separately. Record hashes/raster, old source IDs, visually readable or hold; freeze ledger before comparison.

Compare raw detector vs refined shadow vs Effective gate and cheap ROI policy:
- Candidate precision actual punch, unique uncovered punch precision, physically already-covered rate (unanchored value matches separate), nonpunch rate, uncertain date/direction rate.
- True omitted physical occurrences detected vs missed; no-token/coverage omissions tracked separately. Measure recall on all visually readable page events, not just emitted candidates.
- Wrong physical suppression (critical false negative), duplicate addition/incorrect clock/day/direction, new delivery review pages and actual net recoveries, existing gap co-scheduling, unchanged prior READY and provenance.
- Workload: unique ROI reads/page, duration per candidate and per correct novel event, checkpoints reused, no extra OCR on exact physically covered or already complete ROI. Never infer missing data merely from absence of signal.

Require zero wrong physical suppression in independently verified cohort (report uncertainty; zero errors is not proof of zero population risk), zero fabricated values/duplicate additions or protected history changes; compare statistically meaningful novel-punch precision by stratum and actual time savings before selecting a narrow canary. If precision inadequate, leave suggestions shadow. No tune against confirmatory holdout; any changes require new disjoint validation.

## Integration, no production changes

Keep exact page-sidecar receipt with lot/ref/PDF SHA/layout SHA/effective page hash/source row revision, candidate token/bbox and disposition, evidence producer version, existing gap IDs / event IDs where proven. Run cheap gate after Composition or Inspector preview query (inside exact snapshot), not on every UI repaint. D12 scheduler consumes only active exact candidate evidence, reuses existing recovery task and checkpoint, never converts weak evidence into READY. Add opt-in CLI shadow export (same candidate JSON) and API visualization diagnostics only after tests. Actual gap publication separately versioned and selective after calibrated acceptance, not global parse or automatic closure. Module and replay script remain diagnostics only.

## Opt-in CLI

The detector, Effective gate and CLI live under core/tools + scripts, outside the parser version fingerprint. No existing parser, OCR gap, recovery policy, Workspace/Projection or delivery code is modified. Explicit bounded selection only (up to 2,000 pages); no OCR, no paid calls, no production data writes. Output must be a new diagnostic JSON, includes source/layout/effective hashes, exact candidate regions and dispositions, producer/selection hash, operational revision and checksum. Stale source/layout/revision fails closed; old-layout mismatch is allowed only for a matching literal gold source, with an explicit historical-layout-changed flag. Current workspace read snapshot is rechecked at completion.

PowerShell one line, replace revision and selection as needed:

    py src/scripts/expected_punch_shadow.py --workspace runs/.workspace.sqlite --selection runs/diagnostics/my-selection.json --expected-revision 3319 --out runs/diagnostics/expected-punch-shadow.json

Optional gold comparison (source-bound historical M5 manifest, complete literal gold records only; four limitations retained):

    py src/scripts/expected_punch_shadow.py --workspace runs/.workspace.sqlite --selection runs/diagnostics/adaptive-coverage-20261226/m5-holdout-v1/manifest.json --expected-revision 3319 --gold runs/diagnostics/adaptive-coverage-20261226/m5-holdout-v1/confirmatory-gold-normalized-v2.json --gold-sha bae35c7a054da26f47a6f0cfc2ca8ba6c8b465295baf24225d0bb09946ebb240 --out runs/diagnostics/m5-expected-punch-shadow.json

The M5 source labels don't locate physical clocks (bbox absent): the diagnostic only compares literal multisets per page. Candidate page and lexical hint overlap are *upper-bound associations*, not physical recall or precision; both physical metrics stay null. M5 is a stratified challenge/reference sample, not a population survey. On rev3319, 240/240 source-bound pages shadowed; complete236/5,445 known literals, 13 missing across 5 pages (4 had candidates), 17 no-literal-missing pages had candidates, 310 effective-only literal differences (these are not classified as errors without adjudication), zero candidates on nonattendance, 108 total candidates, lexical upper bound8. This does not justify operational activation.

### Optional receipt-backed dedup (explicit verified ledger only)

Use the existing independently reviewed and hash-bound visual proof ledger with `--visual-ledger <file> --visual-ledger-sha <sha256>`. This does not accept a generic assertion or an automatically found file: the exact supplied ledger and image hashes, source identity and canonical active source ID, exact current frozen words/layout/row/date, active unchanged resulting Effective event and original PDF position all have to agree. Revoked or detached source, ambiguous same-row duplicate, changed proof/region/date, extra unverified token in candidate group or position overlap with other tokens remains HOLD. No source/entity/anchor is mutated, no event or gap is published. Historical position-only event may be recognized only from these exact receipts, never from tuple equality. The base geometric disposition remains available in the diagnostic output.

Enriched positive40 regression (39 independently verified additions, plus Lecco U14:32 old sealed preimage): geometry selected all40 original regions, 35 exact and5 larger groups, strict low-confidence OCR only6. This is a known-positive regression, not population recall or precision. After publication, the explicit source ledger proves28/39 whole candidate groups already covered;11 remain HOLD (larger group or position overlaps). Lecco new semantic layout no longer emits a related candidate. Do not blanket-enable gaps from this result. The separate blind24 contained four visible `p` qualified literal entries, unresolved operational semantics, and zero confirmed nonqualified missing punches: keep qualifier HOLD.

Example after obtaining the exact current revision and a page-selection file:

    py src/scripts/expected_punch_shadow.py --workspace runs/.workspace.sqlite --selection runs/diagnostics/adaptive-coverage-20261226/d12-expected-punch-dedup/positive-39-page-selection.json --expected-revision 3359 --visual-ledger runs/diagnostics/pisa-layout-audit-20261226/general-format-confirmed-39-rebound-rev3319.json --visual-ledger-sha a4b89937ee0a4e22d3bfd92dc835a8d08ba5d263393324bbdea8535717aa5a19 --out runs/diagnostics/verified-receipt-shadow.json
