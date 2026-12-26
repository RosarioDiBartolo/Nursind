# Explicit document-scoped D9 promotion (additive first release)

Use only for an independently sealed additive correction with exact original
Parsed/Extract lineage. This is not a general mixed-origin migration or another
source of integrations. It retains the lot's baseline Extract checkpoint and
historical parser descriptor; a distinct `scoped_parser` manifest records the
per-document new run, document input, predecessor/candidate hashes, selected and
retained pages. New lot generation is content-addressed. The old baseline
checkpoint ledger is deliberately not relabelled; ordinary lot-wide Parse now
fails closed for such a manifest until a multi-origin migration is supplied.

## Admission and recovery

The operator supplies a separately sealed bundle containing `request` (schema
`nursind.scoped_parser_patch.v1`, expected Workspace revision and Parsed
generation, exact patch selector/from/to, full new run descriptor, document
input and before/after hashes, exact parsed/reused refs, READY addition proofs,
lot source-payload digest and prior full READY payload digest) and `candidates`
(mapping document IDs to staged canonical documents). Paths are relative to the
bundle. Only exact explicit additive page selectors are admitted; every changed
page must have at least one approved exact new READY parser event. Existing
Parsed event/gap-bearing pages, existing integration-bearing target documents,
previously scoped docs and target approved OCR overlays are rejected. Unrelated
mixed parser origins or unchanged OCR overlay receipts do not expand scope.

The command is an explicit write, not a dry run:

```
python src/scripts/promote_scoped_parser.py <artifacts-dir> --bundle <sealed-bundle.json>
```

This path never invokes OCR, broad parsing, or global projection policy advance.
It checks the source PDF SHA, exact Extract input fingerprint, page layout and
ancestry, verifies sealed candidate docs and addition anchor evidence, composes
only selected full documents, proves all previous READY payloads and source
records unchanged and exact additions only, and restores exact retained-page
projection bytes after confirming semantic equivalence (only a missing empty
`dismissed_manual_observations=0` schema-default field is tolerated; no rewrite
of the historical projection). One SQLite transaction publishes the delta and
records the scope; a pending publication journal covers the non-atomic tiny
filesystem pointer. A failed transaction cannot publish partial documents.

```
python src/scripts/promote_scoped_parser.py <artifacts-dir> --recover
```

Recovery checks whether SQLite committed the journal's exact old/new manifest
and repairs only the pointer. It does not rerun or republish any documents. If
unrelated state or digests differ it fails closed. Existing Parsed readers
validate the manifest and document hashes; the inspector reports mixed parser
provenance instead of claiming the whole lot current. Projection-policy drift
remains a separate issue: this command intentionally preserves the prior lot
projection policy, and the normal delivery readiness guard remains in force.

## Limits

This intentionally supports the safe, source-free, additive cohort only. Do
not use it for modified prior dates/events, target documents with AI/manual
sources, changed Extract inputs, or an arbitrary global version upgrade.
Normal Parse on a scoped lot is unavailable until a separately reviewed
multi-origin migration can consume that ledger. Operational use requires
explicit review of the sealed bundle and a backup; no force path.
