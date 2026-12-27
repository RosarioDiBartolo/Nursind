# D12 — Bounded default recovery subset

This wrapper preserves the existing low-confidence ROI policy byte-for-byte.
Instead of building all ~6k candidate pages and serializing every held task,
it uses a sealed exact read-only prefilter of 63 pages, then rechecks each
using the original default region_tasks and canonical current Effective,
Parsed, source rows, READY stream and manifest. Only the exact old full
census/triage + current refreshed cache and complete manual_evidence change
journal are allowed; affected lots are excluded. All HOLD dispositions on the
selected pages are retained. The historical global census remains historical;
no silent rebind of changed documents.

No overlap with any 146 strict-high triage regions (original PDF physical
coordinates, including rotation). Within subset, duplicate/overlapping
physical regions are held. At most 30 fresh ROI attempts and 247 exact
historical candidates. Historical claims are looked up using their original
sealed result, exact source/layout/token/text/bbox and original policy; if
missing, HOLD, never silently send them to OCR. Each task remains original
default policy and checkpoint schema, wrapper scheduling is separate.
Existing exact result checkpoint reused, no read or overwrite. New OCR is
two local variants, one CellReader; proposal-only, never event admission.

Current exact 3361 preflight: 63 pages, 11 fresh, 242 historical, 423 HOLD in
13.3s; all exact current candidate identities verified. 253 eligible tasks
are evidence work, not 253 verified missing punches. Prefilter report
e241e2b9a6827e496b3212d70d340172380f8f017333907bc161a33d8f2c176f.

Plan-only default:

py src/scripts/recover_geometry_subset.py --workspace runs/.workspace.sqlite --cache runs/.geometry-gaps.sqlite --cache-sha <current-cache sha> --census runs/diagnostics/expected-punch-full-census-20261226/rev3359/census.sqlite --census-sha <census sha> --triage runs/diagnostics/expected-punch-full-census-20261226/rev3359/high-confidence-target-triage.json --triage-sha 155bf53fba46e578e5ef5e4e8bfb779c021aae08cb8ea273f74fc9f325dd83ae --prefilter runs/diagnostics/adaptive-coverage-20261226/d12-high-confidence-full/default-prefilter-counts.json --prefilter-sha e241e2b9a6827e496b3212d70d340172380f8f017333907bc161a33d8f2c176f --historical-revision 3359 --revision 3361 --max-fresh 30 --max-historical 247 --out runs/diagnostics/default-geometry-subset-rev3361

Add --execute --history-root runs/diagnostics/d11-rollout-20261226/b1-row-token-recovery/pages --history-root runs/diagnostics/d11-rollout-20261226/b2-row-token-recovery/pages to run bounded local and historical evidence.

After a later user edit, use a refreshed current cache and current revision,
same output plus --rebind-output. Old plan/report archived, only retained
exact task ID subset allowed and source/predecessor identity rechecked,
completed receipts reused without reread. Unknown journal or stale cache
rejects. No operational, parser or Extract writes.
