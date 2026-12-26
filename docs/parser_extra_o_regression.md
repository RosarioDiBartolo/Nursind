# D9 — bounded extra-O explicit punch regression (shadow)

## Evidence and rule

The visual ledgers `interim-ready-visual-verdict-1215.json` and
`interim-ready-visual-verdict-1315-additional.json` confirm 62 missing punches
on previously READY pages. Twenty match this narrow lexical family. An intact
E/U followed by an extraneous alphabetic O/o before a complete zero-prefixed
morning clock was dropped by strict existing grammar. Repair only exact
`[EU][oO]0[1-9]:[0-5]d` (where d is a decimal digit), a measured OCR confidence
below 65, a positively observed daily lane, two different independently
recognized pristine single-word explicit peers of the same direction in the
same physical band/section, and no existing overlapping event or accounting
region. Preserve the original word, bbox and normalization provenance. Do not
infer a direction from currency symbols, substitute numeric zeroes, guess
corrupt digits or repair compact or decorated forms without further evidence.
The 13:15 candidate-only census contains 127 exact-shaped raw tokens on 97
pages (97 already represented, 21 unrepresented, 8 unverified date, 1 outside a
proven punch slot). This is not a full selector census or a truth ledger.

## Frozen replay at Workspace revision 1497

Read-only replay of 3 actual documents and 14 target pages, with exact
source and layout evidence, confirmed overlay and prior input fingerprint;
all 197 non-target pages were preserved byte-for-byte. Of 20 independently
visual gold reads, 11 are emitted and 9 remain unresolved under the peer
constraints. **All 11 new IDs on 10 pages** now pass the baseline no-loss,
no-change checks. Every previous READY ID-to-date/time/direction map has the
same digest, and all prior source payloads and active manual revisions are
preserved. There are zero unexpected added IDs. This is diagnostic validation,
not approval to publish or to extrapolate the sample to all pages.

Initial replay v1 exposed an ordinal regression on Pisa AUSL 2026 p61 and
p63: inserting the recovered event before the existing event reassigned its
ID. The exact-ID guard rejected both. The narrow `EXTRA_O_NORMALIZATION`
allocation in `page_analysis` now places only new extra-O events after
legacy and earlier Lecco MARKER events. Both prior HOLD cases pass v2 with
unchanged old ID map and one exact additional event each. The synthetic
test covers the first-in-row scenario and rejects an ID swap even if the
physical event multiset is unchanged.

Final local diagnostic report:
`runs/diagnostics/d11-rollout-20261226/extra-o-frozen-replay-v2.json`
(SHA256 `3c47f7a3ded57b57a8eb5f0b51f6cfa1a5b1561245c3c8eb4269e0112994f5b8`).
It includes per-page previous/current retained map digests, source digests,
exact addition IDs and anchors. Keep all unverified candidates and unresolved
reads held pending independent proof; production remains untouched.

## D9 transition declaration (proposal only)

- 1.1.9 config `max_unmatched_examples_per_file=5` fingerprint
  `6f66fe3c1734a22761758f13dfce70240273f0545ba5cf18cd5b5bb6d6d39e30`.
- 1.1.10 config 5 fingerprint `43382e92abf91cc25ed780965f5c81d22b92c4d264bdf4afd4a089a9679125a7`.
- Selector `explicit_extra_o.v1`, scope page. Includes all exact raw shapes
  irrespective of confidence/state, with fail-closed unknown layouts.
- For a direct transition from the older D11 baseline, use
  `d11_lecco_continuation_short_date_extra_o.v1`, a conservative union of all
  intervening selectors. Never use a 1.1.7/1.1.9 declaration against 1.1.10.
- `ADDITION_SELECTORS` demands exact hash-bound additions in protected
  publication; `parse_checkpoints` rejects fallback without a hold declaration.
  Existing READY IDs, source payloads and active revision identities must remain
  exact. No executable operational declaration yet, because full scope and
  unverified pages are not protected by independent proofs.

### Test results

76 focused tests passed plus Ruff and `git diff --check`. The source OCR,
checkpoint outputs, Workspace and backend are unchanged. The full selector
scope, including previously complete pages outside the gold sample, still
requires source-bound declaration, exact proof and independent validation.
