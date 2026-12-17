# Manual sources in Workspace

Manual sources can be edited or permanently removed from the authoritative
Workspace source table. AI readings/history and Parsed are never edited or
deleted by these operations. AI alternatives retain activation controls.
Deletion leaves only the operation metadata in the changes table; it is not
a recoverable source. No automatic cleanup of previously inactive records is
performed. They can be removed explicitly.

POST /api/workspace/manual-source takes lot, ref, revision and action:
- delete: source_id (required)
- reset: all manual sources (active and inactive) on this page
- edit: source_id and changes. Supported active records are native event
  revisions (attributes and reason), page classification (state and reason),
  manual period/row-date (date). Historical unsupported formats can be removed
  but not rewritten. Existing classification evidence is revalidated.

Deleting/replacing a manual source recomposes its document and refreshes the
projections atomically; conflicts in dependent accepted revisions/proposals
reject the transaction. Existing evidence-bound classification can become stale
and require review. Existing deliveries remain snapshots; regenerate if stale.

CLI: workspace delete-manual LOT PAGE_REF SOURCE_ID; reset-manual LOT PAGE_REF;
edit-manual LOT PAGE_REF SOURCE_ID CHANGES_JSON. Revoking a manual source also
deletes it; reactivation is reserved for AI. No schema migration required.
