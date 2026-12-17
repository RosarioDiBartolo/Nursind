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
`npm --prefix tools/page-inspector run dev`. Open the Vite URL; the root opens `/runs`, the only operational frontend.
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

The container requires remote authentication because it binds all interfaces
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
- VITE_API_BASE_URL: unset for same-origin Worker proxy; use an HTTPS API hostname only for the separate-origin deployment

Connect the frontend custom domain and configure its exact origin in
NURSIND_ALLOWED_ORIGINS. Git pushes to NursindExplorer/main rebuild and deploy the Worker
automatically after Git integration is configured; updating the submodule
pointer is not required for deployment. No credentials in VITE_* variables.
The frontend repository contains wrangler.jsonc, which serves dist with SPA routing.
Protect the frontend hostname (including workers.dev, or disable that endpoint)
and review Cloudflare logs
and data handling before using real personnel data. The API must authenticate independently even if the frontend is also protected.

The Cloudflare account, domains, Access policy and named tunnel must be
configured by the operator. They are not provisioned by this repository.

## No custom domain: Worker Access + ngrok

Use the existing workers.dev URL as the only browser-facing application. The
Worker proxies /api/* to the local backend through ngrok. Access protects the
entire Worker, including static assets; use a production policy restricted to
specific authorized reviewers. Find the application AUD tag in Zero Trust
> Access > Applications and the HTTPS team domain in Zero Trust settings.
The Worker and the Python API both validate the same signed Access JWT.

Set these **runtime** variables (Worker Settings > Variables and Secrets):

- NURSIND_BACKEND_URL: HTTPS ngrok dev-domain origin (no path)
- NURSIND_ACCESS_ISSUER: HTTPS Cloudflare Access team domain
- NURSIND_ACCESS_AUDIENCE: Worker Access application AUD tag

Remove VITE_API_BASE_URL from the Worker build variables if present, so the
browser calls /api/* on its own origin. Redeploy after a build-variable change.
Runtime variables are preserved by Wrangler across Git deployments.

Stop any existing tunnel and unauthenticated backend before configuring.
In a PowerShell terminal with the venv activated:

```powershell
New-Item -ItemType Directory -Force runs-test | Out-Null
$env:NURSIND_ACCESS_ISSUER = "https://YOUR-TEAM.cloudflareaccess.com"
$env:NURSIND_ACCESS_AUDIENCE = "YOUR-WORKER-ACCESS-AUD"
$env:NURSIND_ALLOWED_ORIGINS = "https://nursindexplorer.YOUR-SUBDOMAIN.workers.dev"
nursind serve --runs runs-test --state-dir .nursind-server/test --port 8765
```

Before opening the tunnel, check anonymous access on loopback:

```powershell
curl.exe -i http://127.0.0.1:8765/api/health
```

It must return HTTP 401. If it returns 200, stop and fix authentication.
Then start ngrok in another terminal with `ngrok http 8765`. Disable ngrok
Full Capture in account observability settings and disable local web inspection
if supported by the installed agent. Do not retain tokens or review content
in proxy logs. Keep Worker request logging of sensitive paths disabled.

Verify the direct ngrok /api/health request with no JWT returns 401 (use the
ngrok-skip-browser-warning request header), and that the workers.dev site
prompts for login in a private browser window. After authorized login, open
the Worker's /api/health (expect status ok) and /runs (empty test catalog).
Check the browser uses the workers.dev origin for all API requests.
Exercise PDF ranges, rejected origins and review writes on synthetic data.
Only after tests and approval for processing employee data via Cloudflare and
ngrok, stop the test backend and run with --runs runs and the same Access
configuration. The public ngrok endpoint must never run with local-only mode.
No Cloudflare domain purchase is needed. The operator must provision the
Access policy and runtime variables; code deployment alone is not sufficient.


## Alternative: private proxy mode without Cloudflare Access login

The existing Access configuration remains the default during migration. The
explicit proxy mode replaces user authentication with a browser-native HTTP
Basic prompt over HTTPS, and uses a different credential for the Worker-to-API
connection. There is no anonymous remote mode. All static routes and API calls
require authentication. This single-reviewer/shared-password mode does not
provide per-user identity or account revocation; rotate secrets to revoke access.

Stop ngrok and the local server before changing modes. Generate two independent
random secrets locally (64 lowercase hexadecimal characters each):

```powershell
python -c "import secrets; print(secrets.token_hex(32)); print(secrets.token_hex(32))"
```

Store both securely; do not paste them into chats or Git. In Worker Settings >
Variables and Secrets, configure the following runtime values:

- NURSIND_AUTH_MODE: proxy (Text)
- NURSIND_EXPLORER_PASSWORD: first random value (Secret)
- NURSIND_BACKEND_TOKEN: second random value (Secret)
- NURSIND_BACKEND_URL: existing HTTPS ngrok origin (Text)

Leave VITE_API_BASE_URL unset. The backend requires only the second secret.
From the activated Python environment, set its authentication mode and origin:

```powershell
$env:NURSIND_AUTH_MODE = "proxy"
$env:NURSIND_ALLOWED_ORIGINS = "https://nursindexplorer.YOUR-SUBDOMAIN.workers.dev"
$secure = Read-Host "Backend token" -AsSecureString
$env:NURSIND_BACKEND_TOKEN = [System.Net.NetworkCredential]::new("", $secure).Password
Remove-Variable secure
New-Item -ItemType Directory -Force runs-test | Out-Null
nursind serve --runs runs-test --state-dir .nursind-server/test --port 8765
```

In this mode old Access environment variables are not used. The server log
must say auth=proxy. Test anonymous loopback /api/health: it must return 401.
Then run ngrok with local inspection disabled and turn off full capture.
Check the anonymous ngrok endpoint returns 401 as well. After the new Worker
and its secrets are deployed, disable Access on its production route, then
verify that a private browser window gets a native authentication prompt, not
an anonymous catalog. Use username nursind and the first secret. Verify the
Worker /api/health returns 200 after authentication; test synthetic PDF ranges,
Workspace reads and review writes. Do not mount real operational runs until
all checks pass and use of external services is authorized.

For a container use the same proxy mode, pass NURSIND_AUTH_MODE,
NURSIND_BACKEND_TOKEN and NURSIND_ALLOWED_ORIGINS via runtime environment
rather than the Access variables. Never embed credentials in the image.
To revert to Access, stop the tunnel and server, re-enable Access on the Worker,
restore its and the backend's mode to access, then repeat anonymous rejection
checks before exposing the tunnel again.


## Public synthetic demo (no browser login)

The public demo is deliberately isolated from operational data. It creates a
fresh temporary synthetic lot and PDF, with one example page and a missing
punch; it never opens the configured runs directory or state directory.
Every write is rejected. Temporary data is removed when the server stops.
The demo uses a separate origin credential and header, not the private
backend credential. The public Worker cannot authenticate to the private API.

Stop the existing tunnel and server. In the backend root's ignored .env file:

```dotenv
NURSIND_AUTH_MODE=demo
NURSIND_DEMO_TOKEN=REPLACE_WITH_RANDOM_64_HEX_CHARACTERS
NURSIND_ALLOWED_ORIGINS=https://nursindexplorer.YOUR-SUBDOMAIN.workers.dev
NURSIND_PORT=8765
```

Generate the demo token with `python -c "import secrets; print(secrets.token_hex(32))"`.
The CLI automatically loads .env from the current working directory without
overriding existing environment variables. Use a fresh terminal if older
variables remain set. Run `nursind serve --mode demo` (it ignores any runs
and state paths). Verify the log shows auth=demo and an anonymous direct
request to /api/health returns 401. Then start ngrok with --inspect=false.

In the Worker runtime settings set NURSIND_AUTH_MODE=demo (Text),
NURSIND_DEMO_TOKEN (Secret; same new token), and retain NURSIND_BACKEND_URL
(Text). Keep VITE_API_BASE_URL unset. After deployment, disable the separate
Cloudflare Access policy on the Worker and open /runs in a private window;
the synthetic catalog needs no user login. The Worker and backend both
reject writes in demo mode. Do not copy real data into the demo.

For local operational use stop ngrok and run `nursind serve --mode local --runs runs --state-dir .nursind-server`,
then start Vite. This explicitly selects loopback-only mode regardless of
remote authentication variables. The private modes remain available.


## Recommended: Google login with one backend for local and remote Explorer

The Worker supports explicit `access-proxy` mode, which validates Cloudflare
Access user JWTs for every request and then supplies a dedicated server-to-server
token to the Python API. This mode does not require the colleague's public IP
and does not change the existing local Vite proxy.

1. Configure Google as an identity provider in Cloudflare Zero Trust
   (Google OAuth client credentials stay in Cloudflare). Protect all traffic to
   the production Worker with Access, restricting Allow to approved email
   addresses. Keep preview URLs disabled.
2. Copy the HTTPS team domain and the Access application's AUD tag.
3. In Worker runtime Variables and Secrets set NURSIND_AUTH_MODE=access-proxy,
   NURSIND_ACCESS_ISSUER=https://YOUR-TEAM.cloudflareaccess.com,
   NURSIND_ACCESS_AUDIENCE=YOUR-ACCESS-APPLICATION-AUD. Retain the existing
   NURSIND_BACKEND_URL and NURSIND_BACKEND_TOKEN (Secret). Do not use the Google
   client ID as the audience. Keep VITE_API_BASE_URL unset.
4. Keep the existing backend root .env in proxy mode, for example:

```dotenv
NURSIND_AUTH_MODE=proxy
NURSIND_HOST=127.0.0.1
NURSIND_PORT=8765
NURSIND_RUNS=runs
NURSIND_STATE_DIR=.nursind-server
NURSIND_BACKEND_TOKEN=YOUR_EXISTING_64_HEX_SECRET
NURSIND_ALLOWED_ORIGINS=https://nursindexplorer.YOUR-SUBDOMAIN.workers.dev
```

Do not copy the Worker access-proxy mode, Google secrets or Access issuer/AUD
into this backend .env. The backend still expects the separate private token.
Local Vite loads that token server-side from the root .env and forwards it to
the loopback API. It is never bundled into browser code.

In this mode legacy IP allowlist and browser password variables cannot bypass
Access JWT validation. Delete them from the Worker only after verifying the
new deployment. The backend rejects unauthenticated direct ngrok requests
and the Worker rejects missing, expired or invalid Access credentials even
when a browser presents an old approved IP or origin token.

Test on synthetic data, including local Vite, authorized Google login from
another network, unauthorized account denial, direct ngrok 401, PDF ranges
and same-origin writes. Use the same backend token and worker origin as
before, so no database migration or reimport is needed. The backend must
remain running with ngrok inspection disabled. Cloudflare account settings
and real-user login tests must be completed by the operator.
All authorized users currently have full operational read/write access;
per-user audit and read-only roles are not yet implemented.


## Permanent private Cloudflare Tunnel via Workers VPC

For the existing Google-login Access-proxy deployment, the ngrok transport
can be replaced with a permanent Cloudflare Tunnel and an HTTP VPC Service
on the same Windows machine as the Python backend. No custom domain or
public hostname route is required. Install cloudflared as a Windows service
using the dashboard's private tunnel token (never commit or share the token).
Create a VPC Service for IPv4 127.0.0.1 and HTTP port 8765 on that tunnel.

The backend .env and local Vite configuration stay unchanged:
keep NURSIND_HOST=127.0.0.1, NURSIND_PORT=8765, the existing
NURSIND_BACKEND_TOKEN, and NURSIND_ALLOWED_ORIGINS containing the Worker origin.
Run the backend in proxy mode, not local-only mode. Workers VPC is a transport,
not a replacement for origin authentication.

The frontend Worker supports NURSIND_BACKEND_TRANSPORT=vpc with
NURSIND_AUTH_MODE=access-proxy and a VPC Service binding named NURSIND_API.
The actual service ID must be added to the frontend's wrangler.jsonc
before enabling this runtime transport. Until then keep the transport
unset (HTTPS). See the frontend README for the binding and permissions.
When VPC mode is selected, the Worker never falls back to public HTTPS.
Keep existing issuer, audience, and matching token, leave VITE_API_BASE_URL
unset. No Workspace migration is involved.

Check local health (anonymous request must return 401), confirm the tunnel
is healthy and verify authenticated /api/health at the existing workers.dev
URL. Test local Vite and authorized/unauthorized remote users with synthetic
data, including PDF ranges. Once verified, stop ngrok and remove the old
Worker NURSIND_BACKEND_URL. The Worker URL and Cloudflare Access application
do not need to change.
