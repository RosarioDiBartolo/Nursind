# Explorer collections — E2–E6 acceptance notes

This increment follows the two user-approved Explorer plans (one Workspace catalog, one shared page collection). Legacy removal is tracked independently by E1; no production catalog activation, backend restart or operational edits were performed by this implementation.

| Feature | Verified | Remaining |
|---|---|---|
| E2 Animate UI Select | Shared Radix animation primitive; existing filter and manual input values preserved; year options 2010–current, all 12 months. Frontend tests/build. | Browser keyboard/popup acceptance on restarted backend. |
| E3 catalog and collections | `/api/blocks` explicit opaque IDs, scopes and operational keys; empty blocks supported; Block View Overview/Pages/Groups/Review reuse PageCollectionView; paginated SQL group/filters/sort. Real read-only probe: 29 managed lots in two blocks; Blocco 1 47,740 pages, 13 lot groups (1.34s); year 2026 1,902 (1.86s); cluster 130 groups incl. ungrouped (2.63s). | Existing per-lot list/detail remains the established Workspace route pending complete operational review parity; imported search is still a separate diagnostic access until snapshot scope becomes a paginated collection. |
| E4 inline Inspector | URL query stores exact lot/doc/page; list stays mounted, resizable split, fullscreen and close; previous/next within filtered group from SQL; old deep links remain accepted. Fixture tests and build. | Live browser interaction/scroll restore acceptance; old detail route compatibility remains until parity. |
| E5 filters | Collapsible contextual sidebar, advanced controls, year/month/state/category facets from current SQL projection, independent sort. No fabricated OCR/parser confidence values. | Secondary hierarchical grouping across two dimensions and unsupported filter fields pending. |
| E6 floating editor | Draggable/minimizable; preview exact selection and revision, two compatible actions in one atomic apply; existing singular manual edits unchanged. Read-only preview computes pure composition; apply CAS recalculates and persists in a single transaction. Fixture tests success/conflict/stale/forced projection rollback. | Cross-lot batch, >100 atomic selection, employee/rotation/delivery/review mutations and multi-action contracts beyond period/classification are not supported. No live apply performed. |

## Atomic editor contract

`POST /api/workspace/selection-edit/preview` takes `{lot, refs, actions, revision}` with 1–100 unique refs from one lot, and action entries `{kind:"period",period:"YYYY-MM"}` or `{kind:"classification",state:"PARTIAL"}`. Preview returns `preview_id`, revision, exact count, ordered actions and ready event delta; it does not persist data. `POST /api/workspace/selection-edit/apply` requires the same request plus `preview_id`. Rechecks revision and validates every action, then projects all affected documents in one transaction. Any failure rolls back the entire selection. The preview ID binds all request fields; replay after a successful apply is rejected by changed revision. An ambiguous response requires refreshing and checking state, not a blind retry.

Ordering is period then classification. Combined closing states (`COMPLETE`, `EMPTY_VALID`, `NON_ATTENDANCE`) and `AUTO` removal are rejected; only nonconclusive classification may be combined with period. Existing active review/approval sources are never replaced by the atomic editor. Single-page established editing remains available separately with its existing validators. AI preparation is separate, never started automatically by the editor.

## Regression checklist

- Cluster group totals, cross-lot membership, stale/unassigned handling, pagination and representative page remain available.
- Effective review continues to use operational issue projection and revision checks; no new review policy.
- Manual periods/events/classification use established pure validators and source semantics; atomic rollback and stale tests exercise synthetic databases only.
- No operational Workspace write, AI/OCR/parsing, push or backend restart performed in E2–E6 validation.
