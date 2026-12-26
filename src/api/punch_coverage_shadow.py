"""Optional read-only route, mount only behind official API authorization middleware."""

import os
from fastapi import APIRouter, Query
from fastapi.responses import JSONResponse

from core.punch_coverage.integration.bridge import lookup


def router(runs, *, enabled=False, generation=None):
    routes = APIRouter()

    @routes.get("/api/workspace/punch-coverage-shadow")
    def coverage(
        lot: str = Query(min_length=1, max_length=1024),
        ref: str = Query(min_length=1, max_length=2048),
        revision: int = Query(ge=0),
    ):
        data = lookup(
            runs,
            enabled=enabled,
            generation=generation,
            lot=lot,
            ref=ref,
            expected_revision=revision,
        )
        return JSONResponse(data, headers={"Cache-Control": "private, no-store"})

    return routes


def configured_router(runs, *, demo=False):
    """Default off; no demo access or client-supplied generation paths."""
    return router(
        runs,
        enabled=not demo and os.getenv("NURSIND_PUNCH_COVERAGE_SHADOW") == "1",
        generation=os.getenv("NURSIND_PUNCH_COVERAGE_GENERATION"),
    )
