# Bulk page review

Experimental feature on `feature/bulk-page-review` in both Nursind and
NursindExplorer. Existing single-page and table APIs remain available.

- GET `/api/thumbnail?lot=…&doc=…&page=1&width=320`: renders the original
  page as PNG; width is a maximum edge, allowed tiers 160/320/640/1280.
  Canonical PDF resolution and existing authentication apply. Cache is private
  under the API state directory, content-addressed, bounded to 256 MiB;
  no public CDN/browser caching. Unhashed remote PDFs are not persisted as
  thumbnails. Clearing the thumbnail cache does not affect operational data.
- POST `/api/workspace/page-state/bulk`: JSON `lot, refs, state, revision`
  and optional `reason`. At most 100 unique references in the same lot.
  Same classification/evidence checks as the single-page operation; individual
  incompatible pages roll back via savepoint. Accepted mutations commit in
  a single transaction with one projection per affected document. The
  response includes `revision` and ordered `results` with `ref, accepted`
  and a rejection `reason` where applicable. A stale input revision rejects
  the whole request with 409. Do not retry unconfirmed requests automatically.
- The Explorer uses the same delivery queue and supports additional state
  and manual classification filters, virtualized thumbnails and explicit
  selection of all filtered results. Only the operational Effective Workspace
  permits classification; preview profiles are read-only.

Run `python -m pytest tests/test_bulk_page_review.py tests/test_workspace.py tests/test_backend_api.py`.
Use a synthetic or disposable workspace for initial browser verification.
The frontend branch requires the backend branch to be running before use.


## Local worktree and Drive-backed documents

The synthetic catalogue uses local PDFs, so its successful thumbnails do not
prove that the separate worktree has access to Drive. Start the experimental
backend from the normal Nursind checkout (using the experimental serve.py
script by path), so the CLI loads the normal checkout's .env and relative
Google token path. Set a separate --state-dir and --port for the experimental
backend. Do not copy secrets into Git. The --runs directory also determines
the Workspace database; use a separate test Workspace for destructive tests.
The thumbnail grid reports safe error codes rather than exposing paths or
credentials. A Drive configuration error, failed download, missing original,
or hash mismatch must be resolved separately; no reconstruction is silently
substituted for the original PDF.
