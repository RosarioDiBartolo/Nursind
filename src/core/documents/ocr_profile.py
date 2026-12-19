"""Opt-in per-page OCR timings, kept outside canonical extraction artifacts."""
from contextlib import contextmanager
from contextvars import ContextVar
from time import monotonic

_pages = ContextVar('ocr_profile_pages', default=None)
_page = ContextVar('ocr_profile_page', default=None)
_call = ContextVar('ocr_profile_call', default=None)


@contextmanager
def capture_profiles():
    pages = {}
    token = _pages.set(pages)
    try:
        yield pages
    finally:
        _pages.reset(token)


@contextmanager
def profile_page(number):
    pages = _pages.get()
    if pages is None:
        yield
        return
    record = {'page_no': number, 'phases': {}, 'calls': [], 'status': 'success'}
    pages[number] = record
    token = _page.set(record)
    start = monotonic()
    try:
        yield
    except BaseException:
        record['status'] = 'failed'
        raise
    finally:
        record['elapsed_seconds'] = monotonic() - start
        _page.reset(token)


@contextmanager
def profile_call(engine, purpose, size):
    page = _page.get()
    if page is None:
        yield
        return
    record = {'engine': engine, 'purpose': purpose, 'pixels': size[0] * size[1],
              'status': 'success', 'phases': {}}
    page['calls'].append(record)
    token = _call.set(record)
    start = monotonic()
    try:
        yield
    except BaseException:
        record['status'] = 'failed'
        raise
    finally:
        record['elapsed_seconds'] = monotonic() - start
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
        phases = record['phases']
        phases[phase] = phases.get(phase, 0) + monotonic() - start


def call_details(**details):
    record = _call.get()
    if record is not None:
        record.update(details)
