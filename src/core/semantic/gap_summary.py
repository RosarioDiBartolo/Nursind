"""Aggregate published semantic evidence without retaining document content."""
from collections import Counter, defaultdict
from dataclasses import dataclass, field

from core.semantic.gap_diagnostics import classify_gaps
from core.semantic.diagnostics import POLICY
from core.semantic.delivery_gaps import DeliveryGaps, POLICY as DELIVERY_POLICY
from core.semantic.event_coverage import page_coverage, COUNTS
from core.semantic.issue_priorities import LEVELS, page_issue_priority

from core.semantic.page_state import functional_state, PENDING

VERSION = 3
FIELDS = ('page_states', 'coverage', 'gap_states', 'resolution', 'priorities', 'categories', 'residual', 'delivery', 'event_coverage', 'delivery_priorities')


def payload(info, summary, report=None, parsed=None):
    result = dict(schema_version=VERSION, stage=info['stage'], generation=info['generation'],
                  diagnostic_policy=POLICY, delivery_policy=DELIVERY_POLICY,
                  delivery_revision=info['delivery_revision'], **summary)
    if info['stage'] == 'effective':
        if report['gap_states'] != summary['gap_states']:
            raise ValueError('Stati delle lacune incoerenti con il merge')
        result['resolution'] = dict(summary['resolution'],
                                    ai_decisions=report.get('ai_review', {}).get('counts', {}))
        result.update(policy=info.get('ai_gap_policy'), merge_algorithm=info['merge_algorithm'],
                      generations=dict(parsed=info['parsed_generation'], effective=info['generation']),
                      comparison=comparison(parsed, summary))
    return result


@dataclass
class Scope:
    gaps: int = 0
    pages: int = 0
    documents: set = field(default_factory=set)
    employees: set = field(default_factory=set)

    def add_page(self, count, document, employee):
        self.gaps += count
        self.pages += 1
        self.documents.add(document)
        if employee:
            self.employees.add(employee)

    def counts(self):
        return dict(gaps=self.gaps, pages=self.pages, documents=len(self.documents),
                    employees=len(self.employees))


def summarize(documents, failed=None, *, reviewed=None, decisions=()):
    states, methods, page_states = Counter(), Counter(), Counter()
    categories = defaultdict(Scope)
    priorities = {level: Scope() for level in LEVELS}
    coverage, residual = Scope(), Scope()
    delivery = DeliveryGaps(failed or {}, reviewed=reviewed)
    by_page=defaultdict(list)
    for decision in decisions:
        by_page[decision['page_ref']].append(decision)
    ready = unnamed = 0
    observed = Counter(dict.fromkeys(COUNTS, 0))
    reasons = Counter()
    for doc in documents:
        key = doc['document_id']
        coverage.documents.add(key)
        for ordinal, page in enumerate(doc['pages'], 1):
            page_states[functional_state(page)] += 1
            employee = page['page_record'].get('source_employee')
            unnamed += int(not employee)
            coverage.add_page(len(page['gaps']), key, employee)
            punch_coverage = page_coverage(page,by_page[page.get('page_ref')])
            count_ready = punch_coverage['effective_ready']
            ready += count_ready
            for gap in page['gaps']:
                states[gap['status']] += 1
                if gap['status'] in ('RESOLVED', 'COVERED'):
                    methods[gap.get('resolution_method') or 'unknown'] += 1
            opened = classify_gaps(page, reviewed=reviewed)
            observed.update({k:punch_coverage[k] for k in COUNTS})
            reasons.update(punch_coverage['not_recovered_reasons'])
            delivery.add(page, key, opened, count_ready, ordinal, punch_coverage)
            if not opened:
                continue
            residual.add_page(len(opened), key, employee)
            levels = Counter(p for _, p, _ in opened.values())
            for level, count in levels.items():
                priorities[level].add_page(count, key, employee)
            for category, count in Counter(c for c, _, _ in opened.values()).items():
                categories[category].add_page(count, key, employee)
    if residual.gaps != sum(states[s] for s in PENDING):
        raise ValueError('Totale lacune aperte incoerente')
    selected, files = delivery.finish()
    delivery_priorities = Counter(dict.fromkeys(LEVELS, 0))
    for item in files.values():
        for kind, count in item['counts'].items():
            delivery_priorities[page_issue_priority(kind)] += count
    return dict(coverage=dict(**coverage.counts(), ready_events=ready, pages_without_employee=unnamed), page_states=dict(page_states),
                gap_states=dict(states), resolution=dict(methods=dict(methods)),
                priorities={k:v.counts() for k,v in priorities.items()},
                categories={k:v.counts() for k,v in sorted(categories.items())},
                residual=residual.counts(), delivery=selected, delivery_files=files,
                delivery_priorities=dict(delivery_priorities),
                event_coverage=dict(**observed, not_recovered_reasons=dict(reasons)))


def totals(rows):
    """Lot is the identity namespace, even for equal display names across lots."""
    groups = defaultdict(list)
    for row in rows:
        for key, value in row.items():
            groups[key].append(value)
    return {k:totals(values) if isinstance(values[0], dict) else sum(values)
            for k, values in groups.items()}


def comparison(parsed, effective):
    def metrics(summary):
        return dict(ready_events=summary['coverage']['ready_events'],
                    open_gaps=summary['residual']['gaps'], **summary['delivery'])
    before, after = metrics(parsed), metrics(effective)
    return dict(parsed=before, effective=after, delta={k:after[k]-v for k,v in before.items()})
