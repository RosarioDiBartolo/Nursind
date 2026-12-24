# Explorer collections — E2–E6 acceptance notes

This increment follows the two user-approved Explorer plans (one Workspace catalog, one shared page collection). Legacy removal is tracked independently by E1; no production catalog activation, backend restart or operational edits were performed by this implementation.

| Feature | Verified | Remaining |
|---|---|---|
| E2 Animate UI Select | Shared Radix animation primitive; existing filter and manual input values preserved; year options 2010–current, all 12 months. Frontend tests/build. | Browser keyboard/popup acceptance on restarted backend. |
| E3 catalog and collections | `/api/blocks` explicit opaque IDs, scopes and operational keys; empty blocks supported; Block View Overview/Pages/Groups/Review reuse PageCollectionView; paginated SQL group/filters/sort. Real read-only probe: 29 managed lots in two blocks; Blocco 1 47,740 pages, 13 lot groups (1.34s); year 2026 1,902 (1.86s); cluster 130 groups incl. ungrouped (2.63s). | Existing per-lot list/detail remains the established Workspace route pending complete operational review parity; imported searches now enter the same paginated collection; their ephemeral snapshot is not permanent storage. |
| E4 inline Inspector | URL query stores exact lot/doc/page; list stays mounted, resizable split, fullscreen and close; previous/next within filtered group from SQL; old deep links remain accepted. Fixture tests and build. | Live browser interaction/scroll restore acceptance; old detail route compatibility remains until parity. |
| E5 filters | Collapsible contextual sidebar, advanced controls, year/month/state/category facets from current SQL projection, independent sort. No fabricated OCR/parser confidence values. | Two-level hierarchical grouping is supported through the same collection query and route-scoped drilldown; unsupported OCR/parser-specific filter fields remain pending. |
| E6 floating editor | Draggable/minimizable; preview exact selection and revision, two compatible actions in one atomic apply; existing singular manual edits unchanged. Read-only preview computes pure composition; apply CAS recalculates and persists in a single transaction. Fixture tests success/conflict/stale/forced projection rollback. | Cross-lot batch, >100 atomic selection, employee/rotation/delivery/review mutations and multi-action contracts beyond period/classification are not supported. No live apply performed. |

## Atomic editor contract

`POST /api/workspace/selection-edit/preview` takes `{lot, refs, actions, revision}` with 1–100 unique refs from one lot, and action entries `{kind:"period",period:"YYYY-MM"}` or `{kind:"classification",state:"PARTIAL"}`. Preview returns `preview_id`, revision, exact count, ordered actions and ready event delta; it does not persist data. `POST /api/workspace/selection-edit/apply` requires the same request plus `preview_id`. Rechecks revision and validates every action, then projects all affected documents in one transaction. Any failure rolls back the entire selection. The preview ID binds all request fields; replay after a successful apply is rejected by changed revision. An ambiguous response requires refreshing and checking state, not a blind retry.

Ordering is period then classification. Combined closing states (`COMPLETE`, `EMPTY_VALID`, `NON_ATTENDANCE`) and `AUTO` removal are rejected; only nonconclusive classification may be combined with period. Existing active review/approval sources are never replaced by the atomic editor. Single-page established editing remains available separately with its existing validators. AI preparation is separate, never started automatically by the editor.

## Regression checklist

- Cluster group totals, cross-lot membership, stale/unassigned handling, pagination and representative page remain available.
- Effective review continues to use operational issue projection and revision checks; no new review policy.
- Manual periods/events/classification use established pure validators and source semantics; atomic rollback and stale tests exercise synthetic databases only.
- No operational Workspace write, AI/OCR/parsing, push or backend restart performed in E2–E6 validation.

## Imported search and hierarchy

Imported JSON retains its query/evidence locally; only canonical page identities are sent in bounded chunks to a temporary collection session (1 hour, process-local). Exact identities are reverified on Workspace revision changes, stale and missing pages are counted separately and excluded. No arbitrary SQL is executed by Explorer; no Workspace mutation is made. Session expiration requires reimport. The same paginated collection is used for pages, filters, groups and inline navigation. Secondary group drilldown intersects primary group filters (maximum two levels). Backend fixture validates valid/stale/missing and idempotent append; frontend route tests validate secondary scope.


Headless Chrome smoke on an isolated synthetic Workspace and the built frontend confirmed block collection (2 pages), filter sidebar/year selector, inline Inspector open/fullscreen/close and imported search in the shared collection. Fixture PDF source was intentionally absent, so PDF rendering failed; no live PDF or operational Workspace was exercised. Hierarchical grouping is verified at the query/routing test level, not full browser interaction. Final focused tests: 8 backend, 55 frontend; frontend build passed.

## Revised single-view plan (supersedes prior E3/E5 navigation)

- Removed block section tabs, alternate delivery/all-pages toggle, quick status buttons and manual/AI batch selector. Delivery issues and data source are sidebar filters. Existing legacy deep links map to the collection; AI remains evidence, not an Explorer action.
- Ordered distinct grouping dimensions: lot, employee, document, effective page category, year, month and cluster where available. No fixed two-level limit; URL carries `group_levels` and exact `group_path`, independent of filters. Dates with no period or multiple distinct periods use explicit unknown/multiple buckets. SQL intersects all path predicates and regular filters; progressive pagination. Open pages of an intermediate group and return through breadcrumbs. Sibling navigation is paged in batches of 40; crossing a page boundary requires the sibling batch control. Old single/secondary grouping links remain readable.
- Viewport-fixed collection shell, independent pane scrolling, resizable Inspector, and filter/collection surface retained during async query navigation. Group-specific grid memory is keyed by revision/filter/path and bounded to 20 scopes. Incompatible group changes clear the Inspector, not the entire document. No full-browser navigation for group clicks.
- Validation: 56 frontend tests; 9 focused backend tests; build and Ruff passed. Headless Chrome with the real built frontend, isolated Workspace fixture and local API: drilldown four levels, page group path, back breadcrumb, intermediate pages, Inspector open; navigation entry count remained one and shell DOM identity unchanged. Document/body/viewport heights all 1000px before and after Inspector opening. No old block tabs or all-pages switch. PDF/render data from real operational workspace, keyboard drag accessibility beyond reorder buttons, large live-group pagination performance and all mobile sizes remain unverified. Backend restart is required to activate the new grouping contract; no live restart or writes performed.

