"""Single selection rule for gap summaries and semantic delivery exports."""
from collections import Counter
from pathlib import Path

from core.drive.io_json import load_json
from core.pipeline.fingerprints import code_digest, fingerprint
from core.semantic.gap_diagnostics import classify_gaps
from core.semantic.event_coverage import page_coverage
from core.semantic.page_state import functional_state
from core.semantic.issue_priorities import manually_reviewed
from core.semantic.manual_gap_review import MANUAL, load_reviews, original_gap
from core.semantic.page_classification import classification

DELIVERY_GAP_CATEGORIES = frozenset({'MISSING_EVENT'})
POLICY = code_digest([__file__, Path(__file__).with_name('gap_diagnostics.py'),
                      Path(__file__).with_name('event_coverage.py'),
                      Path(__file__).with_name('issue_priorities.py'), Path(__file__).with_name('page_state.py')])


def failures(root):
    """Files rejected by extraction and individual failed pages, including missing documents."""
    excluded = root / 'documents/excluded_documents.index.json'
    report = root / 'documents/extract_documents_from_index.report.json'
    failed = {}
    if excluded.is_file():
        for fid, item in load_json(str(excluded))['files'].items():
            if item.get('type') != 'folder':
                failed[fid] = dict(employee=item.get('employee'), pages=[])
    if report.is_file():
        for issue in load_json(str(report)).get('issues', []):
            if issue.get('code') == 'page_extraction_error':
                item = failed.setdefault(issue['source_file_id'], dict(employee=None, pages=[]))
                item['pages'].append(int(issue['page_no']))
    return failed


def manual_pages(root, stage):
    """Use the current operator checkbox, never apply it to Parsed."""
    return frozenset(load_reviews(root)) if stage == 'effective' else frozenset()


def revision(root, failed=None, *, stage='effective', reviewed=None):
    reviewed = manual_pages(root, stage) if reviewed is None else reviewed
    return fingerprint([POLICY, sorted(DELIVERY_GAP_CATEGORIES), failures(root) if failed is None else failed,
                        sorted(reviewed)])


def page_selection(page, opened, reviewed=None, coverage=None):
    """Single operational selection, including exact evidence identities."""
    record = page['page_record']
    manual = manually_reviewed(page, reviewed)
    review = page.get('ai_review')
    counts = Counter()
    gap_ids = []
    coverage = coverage if coverage is not None else page_coverage(page)
    if record.get('source_mismatch'):
        counts['source_mismatch'] = 1
    # Legacy delivery dashboard may be refreshed against the current reversible
    # checkbox without rewriting the pinned semantic generation. Reproject its
    # original gaps only when that acknowledgement has actually been removed.
    state_page = page
    if reviewed is not None and not manual and not classification(page) and any(g['status'] == MANUAL for g in page['gaps']):
        state_page = dict(page, gaps=[original_gap(g) for g in page['gaps']])
    state = functional_state(state_page)
    if state == 'BLOCKED':
        if not counts:
            counts['extraction_error'] = 1
        return dict(counts=dict(counts), gap_ids=[], unrecovered=[], reasons={})
    if state in {'READY','EXCLUDED','CLOSED_WITH_LIMITATIONS'}:
        return dict(counts=dict(counts),gap_ids=[],unrecovered=[],reasons={})
    if coverage['not_recovered']:
        counts['ai_not_recovered'] = coverage['not_recovered']
    if review is not None:
        if review.get('status') != 'ok' and not manual:
            counts['review_pending'] = 1
    elif not manual:
        if reviewed is not None and any(g['status'] == MANUAL for g in page['gaps']):
            opened = classify_gaps(dict(page, gaps=[original_gap(g) for g in page['gaps']]), reviewed=reviewed)
        gap_ids = [ident for ident, (category, _, _) in opened.items()
                   if category in DELIVERY_GAP_CATEGORIES]
        counts['critical'] += len(gap_ids)
        if not gap_ids:
            counts.pop('critical', None)
        if state == 'REVIEW_REQUIRED' and not counts:
            counts['review_pending'] = 1
    # A missing row is an independent structural obligation, even after an
    # AI or page-level review. Only an explicit row disposition can settle it.
    missing_rows=[g['gap_id'] for g in state_page['gaps'] if (g['type']=='missing_daily_row' or
        g['type']=='unresolved_event' and g.get('reason')=='ambiguous_ocr_clock_token') and g['status'] in ('OPEN','CONFLICTING')]
    if missing_rows:
        gap_ids.extend(i for i in missing_rows if i not in gap_ids)
        counts['review_pending']=1
    if classification(page) and not counts:
        counts['review_pending'] = 1
    return dict(counts=dict(counts), gap_ids=gap_ids, unrecovered=coverage['unrecovered'],
                reasons=coverage['not_recovered_reasons'])


class DeliveryGaps:
    def __init__(self, failed, reviewed=None):
        self.files = {}
        self.employees = {}
        self.reviewed = reviewed
        for fid, item in failed.items():
            self.employees[fid] = item.get('employee')
            pages = sorted(set(item.get('pages', ())))
            if pages:
                for number in pages:
                    self._add(fid, number, Counter(extraction_error=1))
            else:
                self._add(fid, None, Counter(extraction_error=1))

    def _add(self, fid, number, counts, reasons=None):
        if not counts:
            return
        item = self.files.setdefault(fid, dict(pages=[], counts=Counter(), page_details={}))
        if number is not None:
            item['pages'].append(number)
        detail = item['page_details'].setdefault(str(number) if number is not None else 'document',
                                                dict(counts=Counter(), reasons=Counter()))
        detail['counts'].update(counts)
        detail['reasons'].update(reasons or {})
        item['counts'].update(counts)

    def add(self, page, document, opened, ready, ordinal, coverage=None):
        selected = page_selection(page, opened, self.reviewed, coverage)
        self.add_selection(page['page_record'], document, ordinal, selected)

    def add_selection(self, record, document, ordinal, selected):
        """Aggregate an already evaluated page selection (also used by Explorer)."""
        fid = record.get('source_file_id') or document
        number = int(record.get('page_no') or ordinal)
        self.employees[fid] = record.get('source_employee') or self.employees.get(fid)
        counts = dict(selected['counts'])
        existing = self.files.get(fid, {}).get('page_details', {}).get(str(number), {}).get('counts', {})
        if 'extraction_error' in existing:
            counts.pop('extraction_error', None)
        self._add(fid, number, counts, selected['reasons'])

    def finish(self):
        for item in self.files.values():
            item['pages'] = sorted(set(item['pages']))
            item['counts'] = dict(item['counts'])
            for detail in item['page_details'].values():
                detail['counts'] = dict(detail['counts'])
                detail['reasons'] = dict(detail['reasons'])
        employees = {self.employees[fid] for fid in self.files if self.employees.get(fid)}
        return dict(gaps=sum(sum(item['counts'].values()) for item in self.files.values()),
                    pages=sum(len(item['pages']) for item in self.files.values()),
                    documents=len(self.files), employees=len(employees)), self.files
