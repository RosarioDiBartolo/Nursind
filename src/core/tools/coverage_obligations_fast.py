"""Isolated same-seal execution memoization for coverage-obligation census.

No producer source changes. The original census owns queue order, identity,
SQLite commits and summary; only deterministic repeated calls inside exact
Analyze Documents page reconciliation are memoized in the private runner.
"""
from collections import Counter
from contextlib import contextmanager
import logging
from pathlib import Path
import time

from core.workspace import coverage_obligations as cov
from core.workspace import analyze_documents as analysis
from core.workspace import analysis_request_recovery as adapter

LOG=logging.getLogger(__name__)


@contextmanager
def exact_page_cache(page,manifest_cache,stats):
    """Cache only same-object, immutable inputs used by the original decide.

    The upstream page is read-only. No branch or exception from decide is
    skipped. All patches are private to the isolated, serial runner and
    restored even on failure. Different arguments delegate to the original.
    """
    context=page.get('integration_context') or {}
    layout=context.get('spatial_context')
    policy=adapter.ocr_recovery_policy
    original_candidates=policy.candidates
    original_eligibility=adapter.page_eligibility
    original_norm=adapter.norm_bbox
    original_extract=analysis.exact_page
    candidates_value=None
    eligible_cached=False
    eligible_value=None
    norm_cache={}

    def candidates(got,*args,**kwargs):
        nonlocal candidates_value
        if got is not layout or args or kwargs:
            return original_candidates(got,*args,**kwargs)
        stats['policy_candidates_calls']+=1
        if candidates_value is None:
            stats['policy_candidates_computed']+=1
            candidates_value=original_candidates(got)
        else:
            stats['policy_candidates_hits']+=1
        return candidates_value

    def eligibility(got,census):
        nonlocal eligible_cached,eligible_value
        if got is not page or census!={}:
            return original_eligibility(got,census)
        stats['page_eligibility_calls']+=1
        if not eligible_cached:
            eligible_value=original_eligibility(got,census)
            eligible_cached=True
            stats['page_eligibility_computed']+=1
        else:
            stats['page_eligibility_hits']+=1
        return eligible_value

    def norm(word,got):
        if got is not layout:
            return original_norm(word,got)
        stats['word_bbox_calls']+=1
        key=id(word)
        if key not in norm_cache:
            norm_cache[key]=original_norm(word,got)
            stats['word_bbox_computed']+=1
        else:
            stats['word_bbox_hits']+=1
        return norm_cache[key]

    def exact(live,row,cache):
        nonlocal layout
        # The existing helper formally accepts a revision/lot-keyed manifest
        # cache. Original census pins and checks its Workspace revision.
        key=(analysis.Workspace._revision(live),row['lot'])
        if key not in manifest_cache and len(manifest_cache)>=64:
            manifest_cache.clear()
        result=original_extract(live,row,manifest_cache)
        # exact_page decompresses a distinct layout object. Bind cache to that
        # object; the original analyze_items then checks page SHA before decide.
        layout=result[2]
        return result

    policy.candidates=candidates
    adapter.page_eligibility=eligibility
    adapter.norm_bbox=norm
    analysis.exact_page=exact
    try:
        yield
    finally:
        policy.candidates=original_candidates
        adapter.page_eligibility=original_eligibility
        adapter.norm_bbox=original_norm
        analysis.exact_page=original_extract


@contextmanager
def accelerate_analyze(*,verify_pages=8):
    """Verify exact semantic/exception parity in a bounded first-page gate."""
    if type(verify_pages) is not int or not 1<=verify_pages<=30:
        raise ValueError('bounded parity gate required')
    original=cov.analyze_items
    stats=Counter()
    manifests={}
    last_log=time.monotonic()

    def accelerated(db,live,row,job,page,identity):
        nonlocal last_log
        start=time.monotonic()
        stats['analyze_pages']+=1
        checking=stats['parity_checked']<verify_pages
        cached_error=None
        cached_result=None
        try:
            with exact_page_cache(page,manifests,stats):
                cached_result=original(db,live,row,job,page,identity)
        except (ValueError,TypeError,KeyError) as exc:
            cached_error=exc
        cached_time=time.monotonic()-start
        stats['cached_elapsed_ms']+=round(cached_time*1000)
        if checking:
            start=time.monotonic()
            expected_error=None;expected=None
            try:
                expected=original(db,live,row,job,page,identity)
            except (ValueError,TypeError,KeyError) as exc:
                expected_error=exc
            stats['parity_uncached_elapsed_ms']+=round((time.monotonic()-start)*1000)
            stats['parity_cached_elapsed_ms']+=round(cached_time*1000)
            equivalent=(type(cached_error)==type(expected_error) and str(cached_error)==str(expected_error)
                        if cached_error is not None or expected_error is not None
                        else cached_result==expected and cov.pack(cached_result)==cov.pack(expected))
            if not equivalent:
                # The producer catches ValueError/KeyError/TypeError as HOLD.
                # A parity mismatch MUST abort rather than materialize a HOLD.
                raise RuntimeError('coverage obligation cached-analysis parity mismatch')
            stats['parity_checked']+=1
            if stats['parity_checked']==verify_pages:
                LOG.info('Coverage cache parity gate PASS %d/%d | cached=%dms uncached=%dms',
                         stats['parity_checked'],verify_pages,stats['parity_cached_elapsed_ms'],
                         stats['parity_uncached_elapsed_ms'])
        if time.monotonic()-last_log>=15:
            LOG.info('Coverage cache | Analyze pages=%d policy evaluations=%d reused=%d; bbox computations=%d reused=%d',
                     stats['analyze_pages'],stats['policy_candidates_computed'],stats['policy_candidates_hits'],
                     stats['word_bbox_computed'],stats['word_bbox_hits'])
            last_log=time.monotonic()
        if cached_error is not None:
            raise cached_error
        return cached_result

    cov.analyze_items=accelerated
    try:
        yield stats
    finally:
        cov.analyze_items=original
        LOG.info('Coverage cache summary | %s',dict(stats))
