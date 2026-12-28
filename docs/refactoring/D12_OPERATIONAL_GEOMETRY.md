# D12 — Canonical geometry candidate overlay

This increment does not change parser or projection policy, existing source records,
READY events, functional state or delivery state. It creates a separate immutable
snapshot of diagnostic canonical gaps on the existing Effective geometry. It is
not an event admission or a proof of absence. A pending candidate can be seen
on a READY page; a HOLD/no-candidate page is not necessarily complete.

The separate [Workspace page-state reconciliation](../workspace_page_state.md)
can admit a pinned set of open regions on unreviewed Effective READY pages.
That operation changes the page review state on a shadow copy only. Cache
refresh and the geometry filter never change page or punch eligibility.

## Materialize and expose
After a full, sealed frozen census for both blocks, run:
`py src/scripts/materialize_geometry_gaps.py --workspace runs/.workspace.sqlite --revision <rev> --census <sealed census.sqlite> --sha256 <sha> --out <new cache.sqlite> --visual-ledger <optional exact ledger> --visual-ledger-sha <sha>`

Use the SQLite census checkpoint after final WAL checkpoint and seal (not an
in-progress file). The generator requires every distinct Workspace detail page;
duplicates, stale candidate page payload, changed revision, missing scope and
wrong receipts reject. Candidate verdicts are recomputed from frozen Effective;
external visual suppression is accepted only through the existing explicit
verified active-source receipt checker. Activate the new cache only after
generation succeeds, validates and its revision equals current Workspace, by
atomically replacing the disposable file beside the Workspace named
`.geometry-gaps.sqlite` (close readers or retry a bounded sharing violation).
No original DB row is modified. Retain the prior cache for rollback. On any
revision mismatch the cache is stale and the geometry-only filter fails closed;
ordinary Explorer remains available. The retained census index stores exact
compressed-detail sha, status and source witness. Refresh explicitly using
`--refresh-from <previous sealed cache.sqlite> --sha256 <sha> --revision <new rev> --out <new cache.sqlite>`
with the same optional visual ledger. It scans compressed detail hashes, reuses
unchanged gap bytes and verifies the exact source witness where visual receipts
were applied; only changed/new pages are re-evaluated, removed pages disappear.
A changed detector/producer or visual ledger requires a full census. The old
snapshot is never modified. Automatic triggering after mutation remains future work.

Current Effective/default profile only. Collection filter:
`/api/explorer?block=Blocco%201&collection=1&geometry_gap=1`
(same for Blocco2). Supports pagination/grouping; exposes geometry_gap_status
and per-page geometry_gap_count. Page detail returns
semantic.effective.geometry_gaps and anchored semantic_gap items, diagnostic_only
true, delivery_blocking false, type suspected_punch_region. These cannot be
closed via old page review; each must have independent physical evidence. Bulk mutation/export from geometry filter is prohibited; the filter is diagnostic only.
A literal qualified p/+/$/* clock is classified qualified_punch_semantics_unverified,
manual HOLD, never an OCR error just because parser ignored it. Exact active
physical coverage is suppressed; a same-value tuple without physical identity
is not suppression. HOLD_UNBOUND_ROW/DATE/LAYOUT is not an admitted gap.

## Unified recovery
`py src/scripts/plan_gap_recovery.py --run "runs/Blocco 1" --geometry --all-low-tokens --out <fresh plan.json>`
includes existing canonical gaps, candidate geometry gaps, and all policy-selected
low/malformed tokens from frozen layout, even on READY pages. Exact physical
region is one task despite multiple reasons, larger proven containment defers
child OCR, separate proof for every individual gap. Semantic qualifier HOLD, high-confidence/native language, unanchored or likely represented association
stay manual; OCR is not used to invent a semantic association. Use existing bounded `--probe --ref ... --max-attempts ...` only
when desired; a single CellReader is reused and explicit known rotation required.
A reading is proposal-only; no automatic event/gap closure, no paid calls.
Existing exact historical token receipt reuse and selective reparse/admission
remain separate; the initial tool never replays a batch or publishes inferred
punches. Keep protected old sources/IDs using existing scoped admissions.

This is the safe visible operational candidate layer and common plan entrypoint,
not yet autonomous end-to-end targeted OCR/reparse/promotion or automatically triggered
sidecar refresh following a Workspace edit. Those require exact receipt-index
reuse and current protected document/page ancestry; unknown or mixed origin
must HOLD, not trigger full Parse/OCR.
