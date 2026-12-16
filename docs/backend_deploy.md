# Nursind backend and Explorer deployment

The backend contains the existing pipeline, scripts and core plus a FastAPI
review API. No pipeline step runs on server startup. The API only exposes
Explorer/review operations; there is no remote shell, generic job endpoint or
Drive artifact workspace. Source PDFs retain their existing Drive resolver.

## Local development (PowerShell)

```powershell
python -m pip install -e .
nursind serve --runs runs
# Or without installing the console entry point:
python src/scripts/serve.py --runs runs
```

The frontend is the private RosarioDiBartolo/NursindExplorer repository, pinned at tools/page-inspector. For a fresh clone, run `git submodule update --init --recursive` with an account authorized for the private repository. The backend does not require the submodule. In another terminal: `npm --prefix tools/page-inspector install`, then
`npm --prefix tools/page-inspector run dev`. Open the Vite URL at /runs.
The default API binds to 127.0.0.1:8765; do not tunnel the unauthenticated mode.
The backend state is in .nursind-server by default; use --state-dir to override.
If migrating from the former in-tree frontend, stop the old server and Vite
before updating. Preserve the old directory's ignored files (especially
local-annotations.json and .pdf-cache) outside tools/page-inspector before
initializing the submodule. Copy local-annotations.json into the backend
state directory only if no annotations file already exists there. The PDF
cache may also be copied while stopped. Never commit these files.

## Cloudflare: private API on a local PC

Create a named Cloudflare Tunnel and configure an API hostname under your own
domain pointing to http://127.0.0.1:8765. Configure a self-hosted Cloudflare
Access application covering the entire API hostname, with a policy limited to
authorized personnel (including yourself), not a public Bypass policy. Copy its
application audience tag and your HTTPS team domain. Enable Access's OPTIONS
bypass to the origin for CORS preflights only. Configure cache bypass for the
API hostname; do not cache personnel data. Use two subdomains of the same
site for the frontend and API; third-party cookie blocking can otherwise break
browser authentication.

```powershell
$env:NURSIND_ACCESS_ISSUER = "https://YOUR-TEAM.cloudflareaccess.com"
$env:NURSIND_ACCESS_AUDIENCE = "YOUR-API-APPLICATION-AUD"
$env:NURSIND_ALLOWED_ORIGINS = "https://explorer.example.org"
nursind serve --runs runs --state-dir .nursind-server
```

Run the named tunnel with cloudflared using its configured credentials (never
commit the token). The origin independently verifies the signed Access JWT,
issuer, expiry and audience. Missing/invalid JWTs fail closed. Local mode
rejects public hostnames and non-local origins. Protect the frontend hostname with Access as well, because Explorer URLs can contain document identifiers. The API has one authorization
tier: all users allowed by Access can read and write the configured runs.
Grant access only to trusted reviewers. Do not expose it before validating the
policy, including anonymous GET/POST rejection, allowed and rejected origins,
PDF access, and revision/merge behavior with synthetic data. Visit the API
hostname /api/health in a top-level browser tab to establish an Access session
before opening the frontend. Repeat when the session expires.

## Docker backend

```powershell
docker build -t nursind-backend .
docker run --rm --name nursind-backend -p 127.0.0.1:8765:8765 `
  --env NURSIND_ACCESS_ISSUER --env NURSIND_ACCESS_AUDIENCE --env NURSIND_ALLOWED_ORIGINS `
  --mount "type=bind,source=$((Resolve-Path runs).Path),target=/data/runs" `
  --mount "type=volume,source=nursind-state,target=/data/state" nursind-backend
```

The container requires Access credentials because it binds all interfaces
inside the container. The runs mount must be writable by UID 10001 on Linux.
Google Drive OAuth credentials and source PDF paths need to be configured
for the target environment; never bake them into the image. Existing pipeline
scripts remain available under /app/src/scripts. Keep one backend process per
runs directory; do not run concurrent local/cloud merges for the same lot.
No remote filesystem synchronization is implemented.

## Verification

```powershell
python -m pytest tests/test_backend_api.py tests/test_inspector_refresh.py tests/test_explorer.py tests/test_explorer_block_overview.py
python -m compileall -q src
```


## Frontend deploy (independent from the backend)

Connect the NursindExplorer GitHub repository (not the Nursind parent) to a
Cloudflare Worker named nursindexplorer (Static Assets). Configure:

- production branch: main
- root directory: repository root
- build command: npm test && npm run build
- deploy command: npx wrangler deploy
- build variable NODE_VERSION: 22
- build token: Cloudflare-generated token
- VITE_API_BASE_URL: https://YOUR-API-HOSTNAME

Connect the frontend custom domain and configure its exact origin in
NURSIND_ALLOWED_ORIGINS. Git pushes to NursindExplorer/main rebuild and deploy the Worker
automatically after Git integration is configured; updating the submodule
pointer is not required for deployment. No credentials in VITE_* variables.
The frontend repository contains wrangler.jsonc, which serves dist with SPA routing.
Protect the frontend hostname (including workers.dev, or disable that endpoint)
and review Cloudflare logs
and data handling before using real personnel data. The API's Access policy
is required even if the frontend is also protected.

The Cloudflare account, domains, Access policy and named tunnel must be
configured by the operator. They are not provisioned by this repository.
