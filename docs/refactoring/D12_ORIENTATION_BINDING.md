# D12 — Derived orientation binding for historical omitted zero

The OCR producer historically wrote rotation_ccw only when angle was nonzero
(commit 938f24c first introduced this logic and current ocr.py still has it).
Therefore absence often means zero was omitted, not a failed orientation
detector. This is not a universal proof: historical extraction signature is
an opaque code/packages/options hash. The exact artifact receipt and independent
source geometry must establish the relationship for each page.

This opt-in utility creates immutable versioned proof JSON sidecars, without
rewriting Extract, Parsed, Effective, source PDFs, parser version or projection
policy. The exact completed Extract checkpoint, artifact SHA, PDF SHA, raw
text_layout_v1 schema, producer signature, source revision, page method and
page layout are checked. If manual token text changed, a geometry-preserving
overlay is admitted only when all word and line indices and bboxes, dimensions
and transform metadata match exactly. Unknown transforms/deskew and nonzero
derived rotation are held; this is a narrow historical omitted-zero recovery.

Native proof: compare unique observed literal words and physical PDF display
boxes (PyMuPDF rotation_matrix), with distributed anchors, strong match
and clear negative competing orientation. Scan proof: render the exact original
PDF in grayscale at fixed 1.7 scale, use independent ink integral image and
long-rule removal, deterministic distributed high-confidence frozen word boxes,
strong within-vs-ring contrast, >=24 anchors, >=3 quadrants, >=65% support
and >=0.18 support / >=0.12 median-contrast advantage over competing orientation.
0° and 180° must both be dimensionally possible. Blank, repeated symmetric
layouts and wrong rotation remain held. Raster digest, anchor indices and
all competing scores are sealed; this proves coordinate binding, not any
clock or attendance value. Read a verified ephemeral layout copy with explicit
rotation0; never set it globally or modify stored geometry.

Use prove_orientation_bindings.py --workspace runs/.workspace.sqlite
--selection <sealed bounded selection.json> --selection-sha <sha>
--revision <current revision> --out <new diagnostics proof.json>.
Maximum 30 exact pages, no OCR or publication. Optional --cache <current exact
geometry cache> --cache-sha <sha> --census <sealed historical census>
--census-sha <sha> produces a local ROI evidence plan, exact current page
hash and historical source/layout identity required. Optional --high-triage
<sealed high triage> --high-triage-sha <sha> enables only exact malformed/compact
rows whose strict high gates except historical omitted rotation passed;
targeted selections with triage_row_sha256 restrict to that exact row.
Existing historical token reads are marked reuse-required, never silently
reread. Old Weak/occupied/non-clock/native/unknown-history/source-limited or
padded-neighbor regions remain HOLD. Low confidence unknown direction can be
planned only in an exact strong dated row; readout must explicitly show E/U
in both local variants. Bare clock, ambiguous qualifier, conflicting observed
direction remain HOLD; even explicit E/U agreement is correlated evidence
requiring independent visual proof, not an event admission.

Bounded 12-source sample at rev3363: all exact authoritative raw Extract
artifact receipts verified; 6 native exact and 6 scan strong unique 0°.
Independent physical negative controls 180° rejected. Two Catanzaro p2 examples
included, one text-only overlay with 330 unchanged word boxes. Raw producer
signatures are recorded as opaque version hashes, not falsely equated to
current implementation. The full high triage contains 490 malformed/compact
ROI candidates (392 B1,98 B2 across313 pages) passing all triage gates except
unknown rotation; this is an upper bound, not an instruction to scan all.
A separate four-source selection (two per block) is the initial opt-in plan.

Future extraction should emit explicit selected_orientation_ccw=0 in a
versioned per-page transform receipt, using the existing immutable output/hash
boundaries. Persist this only for new OCR, or migrate older compatible results
with a verified derived receipt like this one. Do not silently rewrite old
layouts or globally invalidate completed OCR: changing ocr.py changes the
extraction signature, so a separate compatibility migration is required.
This patch does not change ocr.py or the default/high recovery policy.
