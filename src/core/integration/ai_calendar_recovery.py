"""Complete missing AI dates from existing, corroborated page evidence only."""
from collections import defaultdict
from datetime import date
import re

from core.integration.ai_review_matching import event_date
from core.integration.observation_matching import refine_position
from core.parsing import calendar_dow, infer_year_month_from_header, infer_year_month_from_text, normalize_text
from core.events.extraction.monthly_header import monthly_title_year_month
from core.events.extraction.workflow_header import workflow_year_month
from core.semantic.anchors import Anchors, item_box, normalize_box
from core.pipeline.fingerprints import fingerprint


def _date(value):
    try:
        return date.fromisoformat(value)
    except (ValueError, TypeError):
        return None


def _period(value):
    try:
        return date(int(value['year']), int(value['month']), 1).strftime('%Y-%m')
    except (KeyError, ValueError, TypeError):
        return None


def _compatible(row, full):
    return (not row.get('day') or str(row['day']).zfill(2) == full.strftime('%d')) and (
        not row.get('dow') or row['dow'] == calendar_dow(full))


def _position_overlap(a, b):
    x = max(0, min(a[2], b[2]) - max(a[0], b[0]))
    y = max(0, min(a[3], b[3]) - max(a[1], b[1]))
    return x >= .5 * (a[2] - a[0]) and y >= .5 * min(a[3] - a[1], b[3] - b[1])


class CalendarRecovery:
    """Immutable page-local context; never use newly added punches as evidence."""
    def __init__(self, page, entries, view, adjacent_month=None):
        self.entities = page['entities']
        self.periods = {i['value'] for i in entries if i['type'] == 'period'}
        self.rows = view.get('row_dates', {})
        self.layout = view.get('spatial_context') or {}
        self.anchors = Anchors(self.layout)
        self.spatial = bool(self.layout and
                            (page.get('geometry') or {}).get('layout_revision') == fingerprint(self.layout))
        self.raw_dates = defaultdict(set)
        self.explicit_dates = set()
        printed_dates = set()
        for evidence in view.get('date_evidence', ()):
            if not isinstance(evidence, dict):
                continue
            full = _date(evidence.get('raw_date'))
            if full:
                printed_dates.add(full)
            line = evidence.get('line_id')
            row = self.rows.get(line) or {}
            if full and line and _compatible(row, full) and _compatible(evidence, full):
                self.raw_dates[line].add(full)
                self.explicit_dates.add(full)
        for item in entries:
            full = _date(item.get('date') if item['type'] == 'event' else
                         item.get('value') if item['type'] == 'date' else None)
            if full:
                self.explicit_dates.add(full)
                lines = self._lines(item)
                if len(lines) == 1:
                    self.raw_dates[lines[0]].add(full)
        self.headers = set(self.periods)
        evidence = view.get('period_evidence') or {}
        month = _period(evidence)
        if month and evidence.get('anchors') and evidence.get('source') in (
                'header', 'monthly_title', 'workflow_header'):
            self.headers.add(month)
        if self.spatial:
            for line in self.layout.get('lines', ()):
                raw = line.get('text') or ''
                # A print/elaboration date is NOT an attendance period.
                text = normalize_text(raw)
                resolvers = [infer_year_month_from_header, workflow_year_month]
                if 'situazione mensile' in text or 'cartellino mensile' in text:
                    resolvers.append(monthly_title_year_month)
                if re.search(r'(?:riepilogo presenze/assenze|elenco timbrature)\s*-\s*[a-z]+\s+\d{4}\b', text):
                    resolvers.append(infer_year_month_from_text)
                for fn in resolvers:
                    year, month = fn(raw)
                    if year and month:
                        self.headers.add(f'{year:04d}-{month:02d}')
        self.months = self.headers | {d.strftime('%Y-%m') for d in self.explicit_dates | printed_dates}
        for row in self.rows.values():
            full = _date(row.get('date'))
            if full and not row.get('weekday_mismatch') and _compatible(row, full):
                self.months.add(full.strftime('%Y-%m'))
        self.single = next(iter(self.months)) if len(self.months) == 1 and not any(
            len(values) > 1 for values in self.raw_dates.values()) and (
            self.headers or len(self.explicit_dates) >= 2) else None
        observed_days = {i.get('day') for i in entries if i['type'] == 'event' and i.get('day')}
        if self.single and not self.headers:
            corroborated = {d.day for d in self.explicit_dates}
            for row in self.rows.values():
                if row.get('day') and row.get('dow'):
                    full = _date(f"{self.single}-{str(row['day']).zfill(2)}")
                    if full and _compatible(row, full):
                        corroborated.add(full.day)
            if not observed_days <= corroborated:
                self.single = None
        self.adjacent = False
        if not self.single and adjacent_month and self.months <= {adjacent_month} and not any(
                len(values) > 1 for values in self.raw_dates.values()):
            # Both adjacent pages explicitly establish the same month. Require
            # independent calendar evidence for EVERY numeric day recovered.
            checked = set()
            contradictory = False
            for row in self.rows.values():
                if row.get('day') and row.get('dow'):
                    full = _date(f"{adjacent_month}-{str(row['day']).zfill(2)}")
                    if not full or not _compatible(row, full):
                        contradictory = True
                        break
                    checked.add(full.day)
            if len(checked) >= 5 and observed_days and observed_days <= checked and not contradictory:
                self.single = adjacent_month
                self.adjacent = True
        if self.single:
            for row in self.rows.values():
                if row.get('day') and row.get('dow'):
                    full = _date(f"{self.single}-{str(row['day']).zfill(2)}")
                    if not full or not _compatible(row, full):
                        self.single = None
                        break

    def _lines(self, item):
        if not self.spatial:
            return []
        refined = refine_position(item, self.layout, anchors=self.anchors, include_tokens=False)
        if not refined:
            return []
        matches = []
        for line, physical in self.anchors.lines.items():
            box = normalize_box(item_box(physical), self.anchors.geom)
            point = refined.get('point')
            if box and (any(_position_overlap(b, box) for b in refined['boxes']) or
                        point and box[0] <= point[0] <= box[2] and box[1] <= point[1] <= box[3]):
                matches.append(line)
        return matches

    def resolve(self, item):
        full, method = event_date(item, self.entities, self.periods)
        if full:
            return full, method
        lines = self._lines(item)
        if len(lines) == 1:
            line = lines[0]
            row = self.rows.get(line) or {}
            possible = self.raw_dates[line]
            if len(possible) == 1:
                value = next(iter(possible))
                if (item.get('day') is None or value.day == item['day']) and _compatible(row, value):
                    return value.isoformat(), 'documentary_row_date'
            if not possible and self.single and row.get('day'):
                value = _date(f"{self.single}-{str(row['day']).zfill(2)}")
                if value and _compatible(row, value) and (item.get('day') is None or item['day'] == value.day):
                    return value.isoformat(), 'documentary_row_period'
        if item.get('day') is not None and self.single and method == 'missing_or_ambiguous_period':
            value = _date(f"{self.single}-{item['day']:02d}")
            if value:
                return value.isoformat(), ('adjacent_period_weekday' if self.adjacent else 'corroborated_page_period')
        return None, method


def adjacent_period(pages, index, entries_by_page):
    """Only bracketed consecutive pages in the same source and employee."""
    if index == 0 or index + 1 == len(pages):
        return None
    triple = pages[index-1:index+2]
    records = [p['page_record'] for p in triple]
    try:
        numbers = [int(r['page_no']) for r in records]
    except (KeyError, ValueError, TypeError):
        return None
    if numbers != list(range(numbers[0], numbers[0]+3)):
        return None
    for field in ('source_file_id', 'source_employee'):
        if not records[1].get(field) or len({r.get(field) for r in records}) != 1:
            return None
    if any(r.get('source_mismatch') for r in records):
        return None
    months = []
    for p in (triple[0], triple[2]):
        entries = entries_by_page.get(p['page_ref'], ())
        candidates = {i['value'] for i in entries if i['type'] == 'period'}
        explicit = {_date(i.get('date') if i['type'] == 'event' else
                          i.get('value') if i['type'] == 'date' else None) for i in entries}
        explicit.discard(None)
        view = p.get('integration_context') or {}
        evidence = view.get('period_evidence') or {}
        month = _period(evidence)
        if month and evidence.get('anchors') and evidence.get('source') in (
                'header', 'monthly_title', 'workflow_header'):
            candidates.add(month)
        if not candidates and len(explicit) < 2:
            return None
        candidates.update(d.strftime('%Y-%m') for d in explicit)
        for row in view.get('date_evidence', ()):
            full = _date(row.get('raw_date'))
            if full:
                candidates.add(full.strftime('%Y-%m'))
        if len(candidates) != 1:
            return None
        months.append(next(iter(candidates)))
    return months[0] if months[0] == months[1] else None
