"""Compact, verified projections of immutable semantic generations."""
import csv
import json
import re
from collections import Counter, defaultdict
from dataclasses import dataclass

from core.drive.io_json import load_json
from core.pipeline.fingerprints import file_digest
from core.pipeline.progress import progress_operation
from core.semantic.generation_storage import PROTOCOL, RECEIPT
from core.semantic.models import CLOSED as DOCUMENTARY_CLOSED
from core.semantic.page_state import SETTLED, PENDING, STATES
from core.semantic.publication import generation
from core.semantic.gap_summary import VERSION

CLOSED = DOCUMENTARY_CLOSED | SETTLED


def _code(value):
    # Do not publish arbitrary error messages, document text or employee names.
    return value if re.fullmatch(r'[A-Za-z_][A-Za-z_0-9.]{0,80}', value or '') else 'other'


class GenerationFiles:
    """Verify only the published files actually read by the diagnostic."""
    def __init__(self, root, stage, ident):
        self.folder = generation(root, stage, {'generation': ident, 'publication_protocol': PROTOCOL})
        self.receipt = load_json(str(self.folder / RECEIPT))
        if self.receipt['generation'] != ident:
            raise ValueError('Receipt does not match generation')

    def checked(self, name):
        path = self.folder / name
        if self.receipt['files'].get(name) != file_digest(path):
            raise ValueError(f'Checksum non valido: {name}')
        return path

    def rows(self, name, required):
        with progress_operation(f'Lettura {self.folder.parent.parent.name}/{name}') as progress:
            with self.checked(name).open(encoding='utf-8-sig', newline='') as stream:
                reader = csv.DictReader(stream)
                if not set(required) <= set(reader.fieldnames or ()):
                    raise ValueError(f'Colonne mancanti: {name}')
                for row in reader:
                    yield row
                    progress.advance()


@dataclass
class Snapshot:
    metrics: dict
    pages: dict
    events: Counter


def _pages(files):
    states, decisions, reasons, kinds, flags = (defaultdict(Counter) for _ in range(5))
    documentary, functional = Counter(), Counter()
    pages, counts, employees, docs, docs_with_events = {}, Counter(), set(), set(), set()
    required = ('source_file_id', 'page_no', 'quality_state', 'decision', 'decision_reason',
                'quality_reasons', 'page_kind', 'review_required', 'events_extracted',
                'rows_considered', 'source_employee')
    for row in files.rows('pages.csv', required):
        key = (row['source_file_id'], int(row['page_no']))
        if not key[0] or key in pages:
            raise ValueError('Identita pagina mancante o duplicata')
        state = _code(row['quality_state'])
        pages[key] = state
        # Older publications stored documentary labels directly in quality_state.
        # Never infer a functional state for these historical snapshots.
        if state in STATES:
            functional[state] += 1
        documentary_state = row.get('documentary_state') or (state if state not in STATES else '')
        if documentary_state:
            documentary[_code(documentary_state)] += 1
        docs.add(key[0])
        if int(row['events_extracted'] or 0):
            docs_with_events.add(key[0])
        if row['source_employee']:
            employees.add(row['source_employee'])
        counts['rows_considered'] += int(row['rows_considered'] or 0)
        counts['review_required'] += row['review_required'].lower() in ('true', '1')
        states[state]['pages'] += 1
        decisions[state][_code(row['decision'])] += 1
        reasons[state][_code(row['decision_reason'])] += 1
        kinds[state][_code(row['page_kind'])] += 1
        for reason in set(filter(None, row['quality_reasons'].split(';'))):
            flags[state][_code(reason)] += 1
    return pages, dict(pages=len(pages), closed_pages=sum(v in CLOSED for v in pages.values()),
                       documents=len(docs), documents_without_events=len(docs - docs_with_events),
                       employees=len(employees), **counts,
                       page_states={k:v['pages'] for k,v in states.items()},
                       documentary_states=dict(documentary), functional_states=dict(functional),
                       decisions_by_state=dict(decisions), decision_reasons_by_state=dict(reasons),
                       page_kinds_by_state=dict(kinds), quality_reasons_by_state=dict(flags))


def _events(files, stage, identities):
    origins, events = Counter(), Counter()
    name = 'events.cleaned.csv' if stage == 'filtered' else 'events.csv'
    keys = ('source_file_id', 'source_page_no', 'event_ts', 'event_kind')
    for row in files.rows(name, (*keys, 'source_origin')):
        origins[_code(row['source_origin'])] += 1
        if identities:
            if not all(row[k] for k in keys):
                raise ValueError('Timbratura senza identita documentale completa')
            events[row[keys[0]], int(row[keys[1]]), row[keys[2]], row[keys[3]]] += 1
    return events, dict(ready_events=sum(origins.values()), events_by_origin=dict(origins))


def _gaps(files, stage, ident):
    with progress_operation(f'Lettura {stage}/gap_summary.json e lacune') as progress:
        summary = load_json(str(files.checked('gap_summary.json')))
        extra = {}
        if summary.get('schema_version') in {2, VERSION}:
            if (summary['generation'], summary['stage']) != (ident, stage):
                raise ValueError('Riepilogo lacune non coerente con la generazione')
            # Only published aggregates; never recompute delivery selection here.
            extra = dict(lots_with_published_v2_summary=1, open_gap_categories=summary['categories'],
                         open_gap_priorities=summary['priorities'], published_delivery=summary['delivery'],
                         event_coverage=summary['event_coverage'])
            if 'delivery_priorities' in summary:
                extra.update(lots_with_delivery_priorities=1, delivery_priorities=summary['delivery_priorities'])
        states, types, reasons = Counter(), Counter(), Counter()
        with files.checked('gap_report.jsonl').open(encoding='utf-8') as stream:
            for line in stream:
                gap = json.loads(line)
                states[_code(gap['status'])] += 1
                if gap['status'] in PENDING:
                    types[_code(gap['type'])] += 1
                    reasons[_code(gap['reason'])] += 1
                progress.advance()
        if extra and dict(states) != summary['gap_states']:
            raise ValueError('Stati delle lacune incoerenti con il riepilogo pubblicato')
        return dict(gap_states=dict(states), open_gap_types=dict(types), open_gap_reasons=dict(reasons), **extra)


def snapshot(root, stage, ident, *, identities=False):
    files = GenerationFiles(root, stage, ident)
    if stage == 'filtered':
        with progress_operation('Lettura filtered/filter_report.json'):
            stats = load_json(str(files.checked('filter_report.json')))['stats']
        pages, metrics = {}, {'filter': {k:stats[k] for k in ('rows_in','rows_out','rows_removed_midnight')}}
    else:
        pages, metrics = _pages(files)
        metrics.update(_gaps(files, stage, ident))
    events, event_metrics = _events(files, stage, identities)
    return Snapshot(dict(metrics, **event_metrics), pages, events)


def compare(before, after):
    transitions = Counter(f'{before.pages.get(k, "NEW")}->{after.pages.get(k, "REMOVED")}'
                          for k in before.pages.keys() | after.pages.keys())
    unrecognized_closed = sum(transitions[f'UNRECOGNIZED->{state}'] for state in CLOSED)
    closed_open = sum(n for transition,n in transitions.items()
                      if (parts := transition.split('->'))[0] in CLOSED and parts[1] not in CLOSED | {'REMOVED'})
    return dict(page_transitions=dict(transitions), unrecognized_to_closed=unrecognized_closed,
                closed_to_open=closed_open,
                events_added=sum((after.events - before.events).values()),
                events_removed=sum((before.events - after.events).values()),
                events_unchanged=sum((after.events & before.events).values()),
                delta={k:after.metrics[k] - before.metrics[k]
                       for k in ('pages','closed_pages','ready_events','rows_considered','review_required')
                       if k in before.metrics and k in after.metrics},
                open_gaps_delta=sum(after.metrics.get('gap_states', {}).get(s,0) for s in PENDING)
                - sum(before.metrics.get('gap_states', {}).get(s,0) for s in PENDING))
