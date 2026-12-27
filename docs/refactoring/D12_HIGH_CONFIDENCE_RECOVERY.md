# D12 — High-confidence malformed-clock ROI pilot

This separate opt-in does not modify the existing low-confidence runner or its
checkpoint policy. It requires the complete current cache and census, plus the
exact sealed high-confidence triage JSON. Only bounded_roi_recovery_pilot records
that also occur exactly in the full triage are eligible. Input seals, candidate
source/layout/Effective and predecessor hashes, canonical region/words, exact
current date and direction evidence, OCR source provenance, physical overlap,
lane and prior-recovery gates are rechecked. Pure alphabetic/causal tokens,
qualifiers, already valid literal clocks, likely represented values, source
limitations, native content, unknown transformations, non-clock shapes and
neighbor overlaps remain HOLD. No relaxation of default low-confidence policy.

The independent high confidence gate uses percentage confidence 65–100 for
every selected OCR token. Only the exact malformed/compact allowlist and strong
date/direction geometry can queue a read. No high confidence is a proof of
semantic correctness. Distinct physical pages, round-robin block then lot,
maximum 30 total planned ROI attempts; a rerun resumes those same tasks rather
than adding another 30. If a valid B2 target fails a safety gate it remains
HOLD, not forced into the pilot.

Plan-only default, no OCR or publication:

py src/scripts/recover_geometry_high.py --workspace runs/.workspace.sqlite --cache runs/.geometry-gaps.sqlite --cache-sha <cache sha> --census runs/diagnostics/expected-punch-full-census-20261226/rev3359/census.sqlite --census-sha <census sha> --triage runs/diagnostics/expected-punch-full-census-20261226/rev3359/high-confidence-target-triage.json --triage-sha 155bf53fba46e578e5ef5e4e8bfb779c021aae08cb8ea273f74fc9f325dd83ae --revision 3359 --limit 30 --out runs/diagnostics/high-confidence-geometry-pilot-rev3359

Add --execute only to run the bounded local raw+contrast OCR. Existing model
preflight, content-addressed PDF checks, exact source geometry, immutable ROI
checkpoints and per-task provenance remain. Prior exact reads are excluded, not
repeated. Result retains all raw readings, literal proposal, optional observed
explicit E/U hypothesis and unresolved separate gap proofs. It is not a
parser or integration admission, independently verified physical evidence and
protected scoped/derived-page admission remain necessary. No data, parser,
Extract or source record is modified by this runner.

Read-only preflight on revision 3359 and exact 41 pilot records: 38 eligible,
2 alpha-family HOLD, 1 padded-neighbor HOLD, 30 bounded distinct physical pages
selected (29 B1, 1 B2) and 8 deferred. These are tentative recovery ROIs, not
30 verified missing punches.
