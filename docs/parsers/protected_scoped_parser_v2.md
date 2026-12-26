# Protected document-scoped D9 v2

This explicit second contract supports independently sealed source-bearing
additions and named same-ID date-only corrections; additive source-free v1 is
unchanged. Ordinary lot Parse still fails closed on mixed scoped manifests.
Where a target document contains mixed historical origins, only explicit
byte-identical HOLD pages may preserve their old origins. Any selected mixed
origin is rejected: no fake origin, no compatibility claim or generic bypass.

The `nursind.scoped_parser_patch.v2` request binds revision/generation, exact
parser run and patch selector, per-document previous/candidate/input digest,
ordered raw source rows (including rowid), effective approved overlay digest,
selected/reused/held page refs and per-page before/after projection and parsed /
effective gap digests. Top-level exact `additions`, `date_changes`, `holds` and
full lot source/READY digests protect the transition. Additions must be named
parser READY entities, never duplicate any existing clock. Prior events must
remain exact except explicit date-only changes; prior manual/AI observations,
revisions and dispositions stay intact. Dates preserve printed 24:00 offset and
calendar weekday. The independent replay may call `retain_scoped_date_order`
BEFORE sealing to retain the original unique semantic order for a named date
repair; the publication never modifies a sealed candidate.

Approved overlay is applied exactly once to immutable Extract JSON, with source
PDF SHA and exact prior input fingerprint. Unknown/mismatched overlay or origin
fails closed. In-place selected page/entity/gap updates preserve document/page
primary keys, source rowids/order/active/payload and all untouched pages. Full
selected documents are recomposed with the existing ordered sources and
compared to the sealed projected result. Retained/HOLD projections must remain
semantically exact, and their original bytes are preserved. Whole-lot source and
READY checks enforce exact additions/date transitions; no global parser or
projection policy relabel. Transaction and pointer recovery are shared with v1.

Use the existing explicit command only after a separately reviewed backup and
matching runtime fingerprint:

```
python src/scripts/promote_scoped_parser.py <artifacts-dir> --bundle <sealed-v2-bundle.json>
```

The bundle is `{request, candidates: {document_id: path}}`; path resolutions
are relative to the bundle directory. The request's schema dispatches v2. A
publication interruption uses `--recover` to repair the exact scoped pointer,
not rerun parsing. Scope migration to future global versions remains an
independent task: recover authoritative per-document/prior page ancestry,
compare exact input hashes and use registered compatibility for each origin,
or HOLD. Existing old base checkpoint receipts must never be relabelled.
