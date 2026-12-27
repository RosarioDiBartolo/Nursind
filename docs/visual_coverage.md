# Independent visual coverage (shadow V1)

The visual detector segments glyph groups from the **source PDF raster** before consulting OCR or parser results. It scans every page in the Workspace detail projection, including READY, EXCLUDED, unknown classifications and orientation/date/row HOLD. This is diagnostic evidence, not a second attendance classifier or a certificate of completeness.

## Run (PowerShell, from repository root)

```powershell
.\.venv\Scripts\python.exe src/scripts/visual_coverage.py --revision 3505 --out runs/diagnostics/visual-coverage-v1-rev3505/all.sqlite
```

Use `--block "Blocco 1"` or `--block "Blocco 2-input"` with a separate output for a bounded block, `--limit 5` for a pilot. Reissue the exact command to resume. A sealed source Workspace revision, code digest, policy and block prevent silently mixing results from different inputs. Checkpoint each page in a diagnostic SQLite journal; `pages(lot,ref,status,detail_sha,payload,elapsed_ms)` stores a zlib JSON report. `meta` contains the identity seal and summary. Only ordinary local sequential raster processing; no paid API or OCR calls. The source database is opened read-only, and a revision change stops processing; use a different diagnostic journal for a new revision. Do not copy evidence into the effective state automatically.

## Candidate evidence

- `no_token_ink`: visible glyph group, no OCR intersection.
- `ambiguous_partial_token_overlap`: overlap exists but is not a unique reciprocal >=50% match.
- `token_spans_multiple_visual_groups`: one OCR box covers several independent visual groups (not proof of the count or values of events).
- `attendance_lane_token_semantics_unverified`: text not recognized by the clock grammar in an expected punch lane; **not** conditioned on low OCR confidence.
- `token_occurrence_not_accounted_for`: fewer exact-layout event anchors than visible clock forms in a token. The check is an alert, not an exact semantic correspondence guarantee.
- `visible_group_frame_unbound`: source-raster coordinates only; impossible to bind without further orientation/layout proof.

Each candidate includes normalized box, source/frame identity, role hypothesis, evidence, unique ID and OPEN state. Roles are page-local priors, never a hard veto. Unknown rotation remains HOLD. A provisional image-to-layout match requires identical layout fingerprint, physical dimensions and at least 12 one-to-one reciprocal visual controls, at least half the glyph groups and at least four spatial tiles; even then the frame remains explicitly unbound. Blank/degraded/edge/budget and source/geometry errors cannot imply READY. `CANDIDATES` means observations are available, `HOLD` means physical, coordinate or resource uncertainty, `INDETERMINATE` means no candidate surfaced, not that every punch has been found.

## Verified pilot, 27 Dec 2026

- Synthetic tests: 3 passed (reciprocal coverage, partially intersecting box and giant box with several groups; frame HOLD and candidate visibility).
- Existing independent frozen regression gold: 2 pages, 11 visually confirmed missing punch boxes; source digest, OCR layout fingerprint and raster PNG SHA checked. At 180 DPI, IoU >= 0.5: previous any-overlap veto retains 3/11; V1 reciprocal and multigroup criterion retains 7/11; image segmentation itself produces boxes for 8/11. Remaining 4 misses (including an actual reciprocal-match case) require independent segmentation/semantic validation improvements. No universal precision/recall claim: this is a positive-only two-page regression set.
- Five-page Workspace pilot: 2.42s, all five legacy orientation frames HOLD; four provisional alignments, one unbound. Estimated ~9.8h for 72,590 pages on a single worker without concurrent contention. At 50 pages under concurrent replay ~1.55 pages/s (~13h); actual rate varies with page content. Initial global read-only run is checkpointed at `runs/diagnostics/visual-coverage-v1-rev3505/all.sqlite`.

Subsequent validation must use blinded READY-page holdout and visual non-punch controls, retain AI/manual provenance unchanged, and never conflate mere geometric match with exact clock/day/direction coverage. Regional OCR and admission are separate explicitly verified steps.

