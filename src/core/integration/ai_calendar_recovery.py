"""Complete missing AI dates from existing, corroborated page evidence only."""
from collections import defaultdict
from datetime import date

from core.integration.ai_review_matching import event_date
from core.integration.observation_matching import refine_position
from core.parsing import calendar_dow, infer_year_month_from_header, infer_year_month_from_header_date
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
    def __init__(self, page, entries, view):
        self.entities = page['entities']
        self.periods = {i['value'] for i in entries if i['type'] == 'period'}
        self.rows = view.get('row_dates', {})
        self.layout = view.get('spatial_context') or {}
        self.anchors = Anchors(self.layout)
        self.spatial = bool(self.layout and
                            (page.get('geometry') or {}).get('layout_revision') == fingerprint(self.layout))
        self.raw_dates = defaultdict(set)
        self.explicit_dates = set()
        for evidence in view.get('date_evidence', ()):
            if not isinstance(evidence, dict):
                continue
            full = _date(evidence.get('raw_date'))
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
                for line in self._lines(item):
                    self.raw_dates[line].add(full)
        self.headers = set(self.periods)
        evidence = view.get('period_evidence') or {}
        month = _period(evidence)
        if month and evidence.get('anchors') and evidence.get('source') != 'movement_dates':
            self.headers.add(month)
        if self.spatial:
            for line in self.layout.get('lines', ()):
                raw = line.get('text') or ''
                for fn in (infer_year_month_from_header, infer_year_month_from_header_date):
                    year, month = fn(raw)
                    if year and month:
                        self.headers.add(f'{year:04d}-{month:02d}')
        self.months = self.headers | {d.strftime('%Y-%m') for d in self.explicit_dates}
        for row in self.rows.values():
            full = _date(row.get('date'))
            if full and not row.get('weekday_mismatch') and _compatible(row, full):
                self.months.add(full.strftime('%Y-%m'))
        self.single = next(iter(self.months)) if len(self.months) == 1 and not any(
            len(values) > 1 for values in self.raw_dates.values()) and (
            self.headers or len(self.explicit_dates) >= 2) else None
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
                return value.isoformat(), 'corroborated_page_period'
        return None, method
