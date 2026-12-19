"""Opt-in OCR measurements; never part of canonical layouts or cache identities."""
from contextlib import contextmanager
from contextvars import ContextVar
from os import getpid
from time import monotonic

_pages = ContextVar("ocr_profile_pages", default=None)
_document = ContextVar("ocr_profile_document", default=None)
_page = ContextVar("ocr_profile_page", default=None)
_call = ContextVar("ocr_profile_call", default=None)
_region = ContextVar("ocr_profile_region", default=None)


def _failure(record, exc):
    # Do not publish arbitrary exceptions: they may contain document text.
    message = str(exc).lower()
    record.update(status="failed", error_type=type(exc).__name__,
                  timeout="timeout" in message or "timed out" in message,
                  error_code=next((code for code in (
                      "rapidocr_timeout", "ocr_timeout", "rapidocr_transport_failed",
                      "rapidocr_failed", "ocr_empty_page", "ocr_unavailable", "ocr_invalid_output",
                  ) if code in message), "exception"))


@contextmanager
def capture_profiles(document_id=None):
    pages = {}
    token = _pages.set(pages)
    document = _document.set(document_id)
    try:
        yield pages
    finally:
        _document.reset(document)
        _pages.reset(token)


@contextmanager
def profile_page(number):
    pages = _pages.get()
    if pages is None:
        yield
        return
    record = dict(document_id=_document.get(), page_no=number, worker_pid=getpid(),
                  phases={}, calls=[], status="success")
    pages[number] = record
    token = _page.set(record)
    start = monotonic()
    try:
        yield
    except BaseException as exc:
        _failure(record, exc)
        raise
    finally:
        record["elapsed_seconds"] = monotonic() - start
        record["elapsed_ms"] = record["elapsed_seconds"] * 1000
        record["inferences"] = len(record["calls"])
        record["orientation_attempts"] = sum(c["purpose"].startswith("orientation_") for c in record["calls"])
        record["regional_attempts"] = sum(c["purpose"].endswith("_region") for c in record["calls"])
        _page.reset(token)


@contextmanager
def profile_region(region):
    token = _region.set(region)
    try:
        yield
    finally:
        _region.reset(token)


@contextmanager
def profile_call(engine, purpose, size, *, dpi=None, orientation_ccw=None, region=None):
    page = _page.get()
    if page is None:
        yield
        return
    record = dict(document_id=page["document_id"], page_no=page["page_no"],
                  worker_pid=page["worker_pid"], call_no=len(page["calls"]) + 1,
                  engine=engine, purpose=purpose, pixels=size[0]*size[1],
                  width_px=size[0], height_px=size[1], dpi=dpi,
                  orientation_ccw=orientation_ccw, region=region or _region.get() or
                  {"space": "raster_pixels", "kind": "full_page", "bbox": [0, 0, *size]},
                  status="success", phases={})
    page["calls"].append(record)
    token = _call.set(record)
    start = monotonic()
    try:
        yield
    except BaseException as exc:
        _failure(record, exc)
        raise
    finally:
        record["elapsed_seconds"] = monotonic() - start
        record["elapsed_ms"] = record["elapsed_seconds"] * 1000
        _call.reset(token)


@contextmanager
def measure(phase):
    record = _call.get() or _page.get()
    if record is None:
        yield
        return
    start = monotonic()
    try:
        yield
    finally:
        phases = record["phases"]
        phases[phase] = phases.get(phase, 0) + monotonic() - start


def call_details(**details):
    record = _call.get()
    if record is not None:
        record.update(details)


def page_details(**details):
    record = _page.get()
    if record is not None:
        record.update(details)


def count_page(name, amount=1):
    record = _page.get()
    if record is not None:
        record[name] = record.get(name,0)+amount
