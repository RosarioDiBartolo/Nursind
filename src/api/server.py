"""Official Nursind API. All mutations call the existing pipeline core."""
from contextlib import asynccontextmanager
from tempfile import TemporaryDirectory
import json
import logging
from pathlib import Path
from time import perf_counter
from uuid import uuid4

from fastapi import FastAPI, Request
from fastapi.responses import FileResponse, JSONResponse, Response
from starlette.concurrency import run_in_threadpool
from starlette.background import BackgroundTask
from starlette.middleware.cors import CORSMiddleware
from starlette.middleware.trustedhost import TrustedHostMiddleware

from api.inspector import (Catalog, InspectorService, Reply, ROUTES, POST_ROUTES,
    POLL_ROUTES, PublicationChanged, ArtifactUnavailable, error_reply, log_failure)
from api.security import AccessVerifier, ProxyVerifier, SecuritySettings
from core.pipeline.progress import progress_operation
from core.tools.inspector_pdf import SourcePDFError

logger = logging.getLogger(__name__)
MAX_BODY = 1024 * 1024
# Only manual selection edits support large canonical page sets. Paid review,
# ZIP and every other endpoint retain the original one MiB transport guard.
MAX_SELECTION_BODY = 32 * 1024 * 1024


def render(reply: Reply):
    headers = {"Cache-Control": "private, no-store", **reply.headers}
    if reply.image is not None:
        return Response(reply.image, status_code=reply.status, media_type="image/png", headers=headers)
    if reply.archive is not None:
        return FileResponse(reply.archive,media_type='application/zip',filename='review.zip',headers=headers,
                            background=BackgroundTask(reply.cleanup.cleanup))
    if reply.pdf is not None:
        return FileResponse(reply.pdf, media_type="application/pdf", headers=headers,
                            stat_result=reply.pdf.stat())
    if reply.body is None:
        return Response(status_code=reply.status, headers=headers)
    return JSONResponse(reply.body, status_code=reply.status, headers=headers)


def create_app(runs, state_dir, security=None, *, catalog=None, verifier=None):
    security = security or SecuritySettings.from_env()
    demo_dir = None
    if security.demo:
        if catalog is not None or verifier is not None:
            raise ValueError("Demo uses its own synthetic catalog and verifier")
        from api.demo import build_demo
        demo_dir = TemporaryDirectory(prefix="nursind-demo-")
        root = Path(demo_dir.name)
        runs, state_dir = root / "runs", root / "state"
        try:
            build_demo(runs)
        except Exception:
            demo_dir.cleanup()
            raise
    if catalog is None:
        with progress_operation("Nursind API | scansione lotti") as progress:
            catalog = Catalog(runs)
            progress.finish(details=f"lotti={len(catalog.lots)}")
    service = InspectorService(catalog, Path(state_dir))
    if security.remote and verifier is None:
        verifier = ProxyVerifier(security) if security.proxy_token else AccessVerifier(security)
    @asynccontextmanager
    async def lifespan(app):
        if not security.demo:
            service.geometry_refresh.start()
        try:
            yield
        finally:
            service.geometry_refresh.close()
            if demo_dir is not None:
                demo_dir.cleanup()

    app = FastAPI(title="Nursind API", version="1", docs_url=None, redoc_url=None,
                  openapi_url=None, lifespan=lifespan)

    @app.middleware("http")
    async def authorize(request, call_next):
        origin = request.headers.get("origin")
        if origin is not None and origin not in security.origins:
            return render(error_reply(403, "Origin not allowed"))
        if security.remote:
            token = request.headers.get(security.credential_header, "")
            try:
                valid = await run_in_threadpool(verifier, token)
            except Exception:
                valid = False
            if not valid:
                return render(error_reply(401, "Authentication required"))
        if security.demo and request.method != "GET":
            return render(error_reply(405, "Public demo is read-only"))
        response = await call_next(request)
        response.headers["Cache-Control"] = "private, no-store"
        if security.demo:
            response.headers["X-Nursind-Mode"] = "demo"
        return response

    def execute(route, action, method):
        started = perf_counter()
        request_id = uuid4().hex[:12]
        outcome = "ok"
        try:
            with progress_operation(f"Nursind API | {method} {route} | request={request_id}", quiet=True) as progress:
                reply = action()
                if reply.status >= 400:
                    progress.finish(status="partial", details=f"HTTP {reply.status}")
            response = render(reply)
        except SourcePDFError as exc:
            outcome = "pdf_unavailable"
            reply = error_reply(exc.status, exc.code)
        except PublicationChanged:
            outcome = "publishing"
            reply = error_reply(503, "Event publication in progress; retry shortly")
        except (ArtifactUnavailable, FileNotFoundError):
            outcome = "not_found"
            reply = error_reply(404, "Artifact unavailable")
        except Exception as exc:
            outcome = type(exc).__name__
            log_failure(request_id, route, exc)
            reply = error_reply(500, "Internal server error")
        if outcome != "ok":
            response = render(reply)
        elapsed = (perf_counter() - started) * 1000
        level = (logging.ERROR if reply.status >= 500 and reply.status != 503 else
                 logging.WARNING if reply.status >= 400 or elapsed >= 1000 else
                 logging.DEBUG if route in POLL_ROUTES else logging.INFO)
        logger.log(level, "http_request | request=%s | method=%s | route=%s | status=%s | duration_ms=%.1f | outcome=%s",
                   request_id, method, route, reply.status, elapsed, outcome)
        return response

    @app.get("/api/health")
    def health():
        return render(Reply(body={"status": "ok", "api_version": 1,
                                  **({"mode": "demo"} if security.demo else {})}))

    def get(request: Request):
        route = request.url.path
        return execute(route, lambda: service.get(route, dict(request.query_params)), "GET")

    async def post(request: Request):
        route = request.url.path
        try:
            if request.headers.get("content-type", "").split(";", 1)[0].strip().lower() != "application/json":
                return render(error_reply(415, "JSON required"))
            max_body = MAX_SELECTION_BODY if route in ("/api/workspace/selection-edit/preview", "/api/workspace/selection-edit/apply") else MAX_BODY
            length = request.headers.get("content-length")
            if length is not None and not 0 < int(length) <= max_body:
                return render(error_reply(413, "Request too large"))
            body = bytearray()
            async for chunk in request.stream():
                if len(body) + len(chunk) > max_body:
                    return render(error_reply(413, "Request too large"))
                body.extend(chunk)
            payload = json.loads(body)
        except (ValueError, TypeError):
            return render(error_reply(400, "Invalid JSON"))
        return await run_in_threadpool(execute, route, lambda: service.post(route, payload), "POST")

    for route in sorted(ROUTES):
        app.add_api_route(route, get, methods=["GET"])
    for route in sorted(POST_ROUTES):
        app.add_api_route(route, post, methods=["POST"])
    # Local mode must not be exposed via a public hostname; remote mode verifies
    # every request independently, even if an origin is reachable directly.
    if not security.remote:
        app.add_middleware(TrustedHostMiddleware, allowed_hosts=["localhost", "127.0.0.1", "[::1]"])
    # Outermost: valid browser OPTIONS preflights contain no Access credential.
    app.add_middleware(CORSMiddleware, allow_origins=list(security.origins),
        allow_credentials=True, allow_methods=["GET", "POST", "OPTIONS"],
        allow_headers=["Content-Type", "Range"],
        expose_headers=["X-Published-Generation", "X-OCR-Rotation-CCW", "Content-Length", "Content-Range", "Accept-Ranges"])
    return app
