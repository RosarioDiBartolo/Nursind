"""Single selection rule for gap summaries and semantic delivery exports."""
from collections import Counter
from pathlib import Path

from core.drive.io_json import load_json
from core.pipeline.fingerprints import code_digest, fingerprint

PRIORITIES = ('critical', 'high')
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


def revision(root, failed=None):
    return fingerprint([POLICY, PRIORITIES, failures(root) if failed is None else failed])


class DeliveryGaps:
    def __init__(self, failed):
        self.files = {}
        self.failed = failed
        self.with_events = set()
        self.employees = {}

    def add(self, page, document, opened, ready, ordinal):
        record = page['page_record']
        fid = record.get('source_file_id') or document
        number = int(record.get('page_no') or ordinal)
        self.employees[fid] = record.get('source_employee')
        if ready:
            self.with_events.add(fid)
        state = page.get('quality', {}).get('parser')
        if (state in ('EXTRACTION_ERROR', 'FAILED') or record.get('parse_error')
                or str(record.get('decision')).startswith('error')):
            self.failed.setdefault(fid, dict(employee=None, pages=[]))['pages'].append(number)
        counts = Counter(priority for _, priority, _ in opened.values() if priority in PRIORITIES)
        if counts:
            item = self.files.setdefault(fid, dict(pages=[], counts=Counter()))
            item['pages'].append(number)
            item['counts'].update(counts)

    def finish(self):
        for fid, failure in self.failed.items():
            if fid in self.with_events:
                continue
            item = self.files.setdefault(fid, dict(pages=[], counts=Counter()))
            item['extraction_failure'] = True
            item['pages'].extend(failure['pages'])
            self.employees.setdefault(fid, failure['employee'])
        for item in self.files.values():
            item['pages'] = sorted(set(item['pages']))
            item['counts'] = dict(item['counts'])
        employees = {self.employees[fid] for fid in self.files if self.employees[fid]}
        return dict(gaps=sum(sum(item['counts'].values()) for item in self.files.values()),
                    pages=sum(len(item['pages']) for item in self.files.values()),
                    documents=len(self.files), employees=len(employees)), self.files
