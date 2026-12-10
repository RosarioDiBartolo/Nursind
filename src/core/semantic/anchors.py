"""Translate evidence to normalized layout coordinates without guessing locations."""
import math
import re
from core.pipeline.fingerprints import fingerprint
from core.semantic.models import SpatialAnchor


def geometry(layout):
    return {k: layout.get(k) for k in ('width', 'height', 'rotation_ccw')} | {
        'coordinate_space': 'upright_layout_normalized_top_left',
        'layout_revision': fingerprint(layout) if layout else None}


def normalize_box(box, geom):
    w, h = geom.get('width'), geom.get('height')
    if not w or not h or not isinstance(box, (list, tuple)) or len(box) != 4:
        return None
    try:
        w,h = float(w),float(h)
        x0,y0,x1,y1 = map(float, box)
        if all(map(math.isfinite, (x0,y0,x1,y1))) and 0 <= x0 < x1 <= w and 0 <= y0 < y1 <= h:
            return (x0/w,y0/h,x1/w,y1/h)
    except (TypeError, ValueError):
        pass
    return None


def item_box(item):
    return item.get('bbox') or [item.get(k) for k in ('x0','y0','x1','y1')]


class Anchors:
    def __init__(self, layout):
        self.geom = geometry(layout)
        self.lines = {l['line_id']: l for l in layout.get('lines', []) if l.get('line_id')}
        self.words = {w['word_index']: w for w in layout.get('words', []) if w.get('word_index') is not None}

    def locate(self, item, *, row=False, event=False):
        line = item.get('line_id') or item.get('source_line_id')
        physical = self.lines.get(line, {})
        indices = item.get('word_indices') or []
        if row:
            indices = physical.get('word_indices', [])
        if event:
            match = re.search(r':w(\d+)(?:-(\d+))?$', item.get('source_event_ref',''))
            local = physical.get('word_indices', [])
            if match:
                a,b = int(match[1]), int(match[2] or match[1])
                if 0 <= a <= b < len(local):
                    indices = local[a:b+1]
        if not indices and isinstance(item.get('word_start'), int) and isinstance(item.get('word_end'), int):
            a,b = item['word_start'],item['word_end']
            local = physical.get('word_indices', [])
            if 0 <= a <= b < len(local):
                indices = local[a:b+1]
        if not indices and item.get('page_word_index') is not None:
            indices = [item['page_word_index']]
        if not indices and item.get('word_index') is not None:
            local = physical.get('word_indices', [])
            i = item['word_index']
            if isinstance(i,int) and 0 <= i < len(local):
                indices = [local[i]]
        revision = self.geom['layout_revision']
        indices = tuple(dict.fromkeys(indices)) if revision and all(i in self.words for i in indices) else ()
        boxes = tuple(b for i in indices if (b := normalize_box(item_box(self.words[i]), self.geom)))
        direct = normalize_box(item_box(item), self.geom)
        if row and not direct:
            direct = normalize_box(item_box(physical), self.geom)
        return SpatialAnchor(revision, (line,) if line and revision and line in self.lines else (),
                             indices, boxes or ((direct,) if direct else ()),
                             method='tokens' if indices else 'direct_bbox' if direct else 'none')
