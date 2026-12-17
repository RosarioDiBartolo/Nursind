"""Diagnostic signals for missing reference keys; never infer or repair events."""
from collections import Counter, defaultdict

from core.events.extraction.parsers.column_punches import _clock_groups
from core.events.extraction.parsers.common import iter_layout_lines
from core.events.extraction.parsers.explicit_punches import explicit_signals
from core.integration.observation_matching import refine_position
from core.integration.revision_values import event_attributes
from core.integration.spatial_reconciliation import PDF
from core.semantic.anchors import Anchors, item_box, normalize_box
from core.semantic.models import event_pairing_status


def _overlap(a, b):
    area = max(0, min(a[2], b[2]) - max(a[0], b[0])) * max(0, min(a[3], b[3]) - max(a[1], b[1]))
    smaller = min((a[2]-a[0])*(a[3]-a[1]), (b[2]-b[0])*(b[3]-b[1]))
    return smaller > 0 and area / smaller >= .5


def _local(box, position):
    if not box or not position:
        return False
    point = position.get('point')
    return (any(_overlap(box, b) for b in position['boxes']) or
            bool(point and box[0] <= point[0] <= box[2] and box[1] <= point[1] <= box[3]))


def _region(item, layout, anchors):
    box, point = item.get('bbox'), item.get('point')
    # Broad AI boxes are not reliable witnesses of individual punches.
    if box and (box[2]-box[0] > .20 or box[3]-box[1] > .04):
        box = None
    if not box and not point:
        return None
    oriented = {**layout, 'rotation_ccw': layout.get('rotation_ccw') or 0}
    return refine_position({'spatial_anchor': dict(coordinate_space=PDF,
                            boxes=[box] if box else [], point=point)}, oriented,
                           anchors=anchors, include_tokens=False)


class PageEvidence:
    def __init__(self, page):
        self.events = defaultdict(list)
        for entity in page['entities']:
            if entity['type'] == 'event' and not entity.get('excluded'):
                attrs = event_attributes(entity)
                self.events[attrs['time']].append((attrs, entity))
        self.layout = page.get('integration_context', {}).get('spatial_context') or {}
        self.anchors = Anchors(self.layout)
        self.revision = self.anchors.geom['layout_revision']
        self.verified = bool(self.revision and self.revision == (page.get('geometry') or {}).get('layout_revision'))
        self.clocks = defaultdict(list)
        self.words = []
        self.candidates = defaultdict(list)
        if not self.verified:
            return
        geom = self.anchors.geom
        self.words = [b for w in self.anchors.words.values() if (b := normalize_box(item_box(w), geom))]
        for line in iter_layout_lines({'layout': {'pages': [self.layout]}}):
            for group, time in _clock_groups(line):
                boxes = [normalize_box(item_box(w), geom) for _, w in group]
                self.clocks[time].extend(b for b in boxes if b)
            for event in explicit_signals(line, day=1, dow=''):
                box = normalize_box([event.source_bbox_x0, event.source_bbox_y0,
                                     event.source_bbox_x1, event.source_bbox_y1], geom)
                if box:
                    self.clocks[event.event_time_hhmm].append(box)
        evidence = page.get('diagnostics') or {}
        for candidate in [*evidence.get('punches', ()), *evidence.get('uncertain', ())]:
            if candidate.get('time'):
                box = normalize_box(item_box(candidate), geom)
                self.candidates[candidate['time']].append((candidate, box))

    def classify(self, key, observation):
        date, time, direction = key
        events = self.events.get(time, ())
        position = _region(observation, self.layout, self.anchors) if self.verified else None
        local_events = [(attrs, entity) for attrs, entity in events
                        if entity['anchor'].get('layout_revision') == self.revision
                        and any(_local(box, position) for box in entity['anchor'].get('boxes', ()))]
        if len(local_events) == 1:
            attrs, entity = local_events[0]
            if attrs['direction'] == direction and attrs['date'] != date:
                return 'localized_date_disagreement', {}
            if attrs['date'] == date and attrs['direction'] != direction:
                return 'localized_direction_disagreement', {}
            if attrs['date'] != date or attrs['direction'] != direction:
                return 'localized_multiple_attribute_disagreement', {}
            if event_pairing_status(entity) != 'READY':
                return 'localized_event_not_ready', {}
        if len(local_events) > 1:
            return 'localized_event_ambiguous', {}
        if position:
            candidates = [c for c, b in self.candidates[time] if _local(b, position)]
            if candidates:
                return 'localized_parser_candidate', dict(candidate_reasons=sorted({
                    str(c.get('reason') or c.get('status') or 'unknown') for c in candidates}))
            if any(_local(b, position) for b in self.clocks[time]):
                return 'localized_clock_not_materialized', {}
            if any(_local(b, position) for b in self.words):
                return 'localized_tokens_clock_unrecognized', {}
            return 'localized_no_overlapping_tokens', {}
        # Page-level coincidences only: the same hour may recur on many days.
        if any(a['direction'] == direction and a['date'] and a['date'] != date
               and a['date'][-2:] == date[-2:] for a, _ in events):
            return 'page_time_direction_same_day_other_month', {}
        if any(a['direction'] == direction and a['date'] != date for a, _ in events):
            return 'page_time_direction_other_date', {}
        if any(a['date'] == date and a['direction'] != direction for a, _ in events):
            return 'page_date_time_other_direction', {}
        if not self.verified:
            return 'layout_unavailable', {}
        if self.candidates[time] or self.clocks[time]:
            return 'page_clock_present_unlocalized', {}
        return 'page_clock_not_recognized_unlocalized', {}


def diagnose_missing(page, missing_keys, references):
    if not missing_keys:
        return []
    evidence = PageEvidence(page)
    result = []
    for key in sorted(missing_keys):
        items = references.get(key) or [{}]
        outcomes = [evidence.classify(key, item) for item in items]
        labels = {label for label, _ in outcomes}
        reason = next(iter(labels)) if len(labels) == 1 else 'reference_positions_disagree'
        result.append(dict(key=key, signal=reason, alternatives=sorted(labels) if len(labels)>1 else [],
                           candidate_reasons=sorted({r for _, extra in outcomes
                                                     for r in extra.get('candidate_reasons', ())})))
    return result


def signal_counts(rows):
    return dict(Counter(item['signal'] for row in rows for item in row.get('missing_diagnostics', ())))
