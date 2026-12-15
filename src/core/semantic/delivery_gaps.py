"""Single selection rule for gap summaries and semantic delivery exports."""
from collections import Counter
from pathlib import Path

from core.drive.io_json import load_json
from core.pipeline.fingerprints import code_digest, fingerprint
from core.semantic.gap_diagnostics import classify_gaps
from core.semantic.manual_gap_review import MANUAL, load_reviews, original_gap

PRIORITIES = ('critical',)
POLICY = code_digest([__file__, Path(__file__).with_name('gap_diagnostics.py')])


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
    return fingerprint([POLICY, PRIORITIES, failures(root) if failed is None else failed,
                        sorted(reviewed)])


class DeliveryGaps:
    def __init__(self, failed, reviewed=None):
        self.files = {}
        self.employees = {}
        self.reviewed = reviewed

    def add(self, page, document, opened, ready, ordinal):
        record = page['page_record']
        fid = record.get('source_file_id') or document
        number = int(record.get('page_no') or ordinal)
        self.employees[fid] = record.get('source_employee')
        # A completed review is an operational exclusion, not proof of
        # semantic resolution. Keep the published gaps and residual counts.
        manual = (page.get('page_ref') in self.reviewed if self.reviewed is not None
                  else any(g['status'] == MANUAL for g in page['gaps']))
        ai = (page.get('ai_review') or {}).get('status') == 'ok'
        if not record.get('source_mismatch') and (manual or ai):
            return
        if self.reviewed is not None and not manual and any(g['status'] == MANUAL for g in page['gaps']):
            # The operator may have unchecked a page after the last merge.
            # Reopen only for the delivery projection, without editing Effective.
            opened = classify_gaps(dict(page, gaps=[original_gap(g) for g in page['gaps']]))
        counts = Counter(priority for _, priority, _ in opened.values() if priority in PRIORITIES)
        if counts:
            item = self.files.setdefault(fid, dict(pages=[], counts=Counter()))
            item['pages'].append(number)
            item['counts'].update(counts)

    def finish(self):
        for item in self.files.values():
            item['pages'] = sorted(set(item['pages']))
            item['counts'] = dict(item['counts'])
        employees = {self.employees[fid] for fid in self.files if self.employees[fid]}
        return dict(gaps=sum(sum(item['counts'].values()) for item in self.files.values()),
                    pages=sum(len(item['pages']) for item in self.files.values()),
                    documents=len(self.files), employees=len(employees)), self.files
