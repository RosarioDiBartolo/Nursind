"""Virtual page and review indexes over a single immutable publication."""
import csv
import json
import logging
from collections import Counter, defaultdict
from bisect import bisect_left
from pathlib import PureWindowsPath

from core.drive.io_json import load_json
from core.pipeline.fingerprints import file_digest, fingerprint
from core.semantic.generation_storage import PROTOCOL, RECEIPT
from core.semantic.publication import generation
from core.explorer.summary_cache import operational_summary
from core.explorer.index_store import indexed_projection, page_decisions
from core.explorer.page_groups import group_pages
from core.explorer.index_projection import operational_issues, AI_ISSUES
from core.semantic.manual_gap_review import MANUAL, original_gap
from core.semantic.page_state import PENDING, functional_state, STATES as FUNCTIONAL_STATES

logger = logging.getLogger(__name__)


def row_order(row):
    return row['employee'], row['name'], row['doc'], row['page']


def navigation(rows, focus):
    if focus is None:
        return None, None, None, None
    pivot = bisect_left(rows, row_order(focus), key=row_order)
    present = pivot < len(rows) and row_order(rows[pivot]) == row_order(focus)
    previous = rows[pivot-1] if pivot else None
    following = pivot + int(present)
    return (pivot if present else None, pivot, previous,
            rows[following] if following < len(rows) else None)


def resolve(root, stage, ident, current):
    if stage not in ('parsed', 'effective'):
        raise ValueError("Unknown stage")
    active = current[stage]
    if not ident or (active and active['generation'] == ident):
        if not active:
            raise ValueError("No current generation")
        return active
    info = dict(stage=stage, generation=ident, publication_protocol=PROTOCOL, document_hashes={})
    folder = generation(root, stage, info)
    receipt = load_json(str(folder / RECEIPT))
    if receipt['generation'] != ident:
        raise ValueError("Generation mismatch")
    info['files'] = receipt['files']
    return info


class ReviewIndex:
    def __init__(self, root, stage, info):
        self.stage, self.info = stage, info
        self.root = root
        self.persistent = False
        self.pages = {}
        self.decisions = defaultdict(list)
        self.open_gaps = defaultdict(list)
        self.published_manual = Counter()
        indexed = indexed_projection(root, info) if 'stage' in info else None
        if indexed is not None:
            records, summary = indexed
            for item in records:
                row = dict(item['row'])
                if stage == 'effective':
                    row['operational_issues'] = operational_issues(item, summary)
                self.pages[row['doc'],row['page']] = row
                self.open_gaps[row['ref']] = item['gaps']
                self.published_manual[row['ref']] = item['manual']
            self.rows = sorted(self.pages.values(),key=row_order)
            self.persistent = True
            logger.info('Explorer | indice SQLite pronto | pagine=%d',len(self.rows))
            return
        coverage = {}
        work = None
        counts = defaultdict(Counter)
        folder = generation(root, stage, info)
        logger.info("Explorer | indicizzazione %s | generazione=%s", stage, info['generation'][:12])

        def checked(name):
            path = folder / name
            if 'files' in info and file_digest(path) != info['files'][name]:
                raise ValueError("Historical projection checksum mismatch")
            return path

        if stage == 'effective':
            report = load_json(str(checked('merge_report.json')))
            coverage = report.get('event_coverage_by_page', {})
            if 'event_coverage_by_page' in report or info.get('merge_algorithm', 0) >= 18:
                if 'files' in info:
                    work = load_json(str(checked('gap_summary.json'))).get('delivery_files', {})
                elif 'delivery_revision' in info:
                    work = operational_summary(root, info)['delivery_files']
            for decision in report.get('ai_review', {}).get('decisions', []):
                ref = decision['page_ref']
                self.decisions[ref].append(decision)
                if ref not in coverage and decision['action'] in AI_ISSUES:
                    counts[ref]['ai', decision['action']] += 1
        with checked('gap_report.jsonl').open(encoding='utf-8-sig') as stream:
            for line in stream:
                gap = json.loads(line)
                ref = gap['page_ref']
                if gap['status'] == MANUAL:
                    self.published_manual[ref] += 1
                base = original_gap(gap) if stage == 'effective' and 'files' not in info else gap
                if base['status'] in PENDING:
                    self.open_gaps[ref].append((base['gap_id'], fingerprint(base), base['reason'],
                                                base.get('reviewable', True)))
                    if base.get('reviewable', True):
                        counts[ref]['gap', base['reason']] += 1
        historical_states = {}
        with checked('pages.csv').open(encoding='utf-8-sig', newline='') as stream:
            for row in csv.DictReader(stream):
                ref, key = row['page_ref'], row['source_doc_json']
                doc, number = PureWindowsPath(key).name, int(row['page_no'])
                if not doc or doc in ('.', '..') or ':' in doc or (doc, number) in self.pages:
                    raise ValueError("Invalid page identity")
                if 'files' in info:
                    if 'docs/' + fingerprint(key) + '.json' not in info['files']:
                        raise ValueError("Unknown historical document")
                    info['document_hashes'][key] = None
                state = row['quality_state']
                if state not in FUNCTIONAL_STATES:
                    if key not in historical_states:
                        document = load_json(str(checked('docs/' + fingerprint(key) + '.json')))
                        if document['document_id'] != key or ('files' not in info and fingerprint(document) != info['document_hashes'][key]):
                            raise ValueError('Historical document identity mismatch')
                        historical_states[key] = {p['page_ref']: functional_state(p) for p in document['pages']}
                    state = historical_states[key][ref]
                if state == 'REVIEW_REQUIRED':
                    counts[ref]['page', state] += 1
                punch_coverage = coverage.get(ref)
                if punch_coverage:
                    for reason, count in punch_coverage['not_recovered_reasons'].items():
                        counts[ref]['ai', reason] += count
                    if punch_coverage['review_status'] != 'ok':
                        counts[ref]['ai', 'review_pending'] += 1
                issues = [dict(source=s, kind=k, count=n) for (s,k),n in counts[ref].items()]
                operational = None
                if work is not None:
                    detail = work.get(row.get('source_file_id') or key, {}).get('page_details', {}).get(str(number), {})
                    operational = [dict(source='review', kind=k, count=n)
                                   for k, n in detail.get('counts', {}).items() if k != 'ai_not_recovered']
                    operational.extend(dict(source='review', kind=k, count=n)
                                       for k, n in detail.get('reasons', {}).items())
                self.pages[doc,number] = dict(doc=doc, key=key, ref=ref, page=number,
                    name=row.get('source_file_name') or doc, employee=row.get('source_employee') or '',
                    events=int(row.get('events_extracted') or 0), state=state, issues=issues, event_coverage=punch_coverage,
                    operational_issues=operational)
        self.rows = sorted(self.pages.values(), key=row_order)
        logger.info("Explorer | indice pronto | pagine=%d", len(self.rows))

    def layers(self, current):
        # A historical receipt alone does not establish a matching parsed parent.
        parsed = current['parsed']
        if self.stage == 'parsed':
            parsed = self.info
        elif not parsed or parsed['generation'] != self.info.get('parsed_generation'):
            parsed = None
        return dict(status='published', parsed=parsed,
                    effective=self.info if self.stage == 'effective' else None)

    def reviewed_row(self, row, reviews):
        ref = row['ref']
        if reviews is None:
            return dict(row, manual_reviewed=bool(self.published_manual[ref]),
                        manual_closed=self.published_manual[ref],
                        manual_remaining=max(0,len(self.open_gaps[ref]) - (self.published_manual[ref] if self.persistent else 0)))
        review = reviews.get(ref)
        gaps = self.open_gaps.get(ref, ())
        closed = [g for g in gaps if review is not None and review.get(g[0]) == g[1]]
        removed = Counter(reason for _, _, reason, reviewable in closed if reviewable)
        issues = []
        for issue in row['issues']:
            count = issue['count'] - (removed[issue['kind']] if issue['source'] == 'gap' else 0)
            if count:
                issues.append(dict(issue, count=count))
        return dict(row, issues=issues, manual_reviewed=review is not None,
                    manual_closed=len(closed), manual_remaining=len(gaps)-len(closed))

    def detail(self, row, reviews=None):
        decisions = (page_decisions(self.root, self.info, row['ref']) if self.persistent
                     else self.decisions.get(row['ref'], []))
        return dict(row=self.reviewed_row(row, reviews), generation=self.info['generation'], decisions=decisions)

    def query(self, q, reviews=None):
        source, kind = q.get('source', 'all'), q.get('kind')
        minimum = max(0, int(q.get('min', 0)))
        limit = min(100, max(1, int(q.get('limit', 40))))
        offset = max(0, int(q.get('offset', 0)))
        review = q.get('view') == 'to-review'
        functional_review = review and not (self.info['generation'].startswith('workspace:') and q.get('stage','effective') == 'effective')
        grouping = q.get('group_by')
        if grouping and grouping not in ('employee', 'document'):
            raise ValueError('Invalid Explorer grouping')
        rows, kinds = [], set()
        document = (q.get('filter_doc') or '').removeprefix('docs/')
        for raw in self.rows:
            if document and raw['doc'] != document:
                continue
            if q.get('employee_id') and raw.get('employee_id') != q['employee_id']:
                continue
            if q.get('employee_unassigned') == '1' and raw.get('employee_id'):
                continue
            row = self.reviewed_row(raw, reviews)
            canonical_queue = (review or source == 'review') and 'operational_queue_eligible' in row
            if canonical_queue and not row['operational_queue_eligible']:
                continue
            manual = q.get('manual', 'all')
            if not canonical_queue and functional_review and manual != 'closed' and row['state'] != 'REVIEW_REQUIRED':
                continue
            if manual == 'closed' and not row['manual_reviewed']:
                continue
            if manual == 'open' and row['manual_reviewed'] and not row['manual_remaining'] and not row.get('operational_issues'):
                continue
            issues = [i for i in row['issues'] if source in ('all', i['source'])
                      or (source == 'review' and i['source'] == 'ai' and i['kind'] != 'protected')]
            if source == 'review' and row.get('operational_issues') is not None:
                issues = row['operational_issues']
            elif source == 'review' and functional_review:
                issues = row['issues']
            kinds.update(i['kind'] for i in issues)
            if kind:
                issues = [i for i in issues if i['kind'] == kind]
            count = sum(i['count'] for i in issues)
            if count < minimum or (review and not canonical_queue and not functional_review and not count and manual != 'closed') or (functional_review and kind and not count) or (q.get('zero') == '1' and row['events']):
                continue
            if any(q.get(k,'').casefold() not in row[k].casefold() for k in ('employee','name')):
                continue
            rows.append(dict(row, issues=issues, count=count))
        if grouping:
            groups, group_total = group_pages(rows, grouping, offset, limit)
            return dict(generation=self.info['generation'], total=len(rows), offset=offset,
                        kinds=sorted(kinds), rows=[], groups=groups, group_total=group_total)
        focus = self.pages.get((q.get('focus'), int(q.get('number') or 0)))
        pos, pivot, previous, following = navigation(rows, focus)
        if pivot is not None:
            offset = max(0, pivot - limit//2)
        return dict(generation=self.info['generation'], total=len(rows), offset=offset,
                    kinds=sorted(kinds), rows=rows[offset:offset+limit], position=pos,
                    previous=previous, next=following)
