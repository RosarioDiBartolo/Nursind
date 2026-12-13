"""Read-only comparisons. Suggestions never become published punches."""
from datetime import date, timedelta

from core.integration.revision_values import event_attributes
from core.semantic.models import event_pairing_status


def continuation(page, decisions, previous):
    """Offer a same-day candidate only for an isolated leading exit in a movement list."""
    record = page['page_record']
    if (record.get('parser_id') != 'movement_list' or record.get('source_mismatch')
            or page['geometry'].get('rotation_ccw')):
        return None
    observations = page.get('ai_review', {}).get('observations', [])
    events = [(i,o) for i,o in enumerate(observations,1) if o.get('type') == 'event']
    if len(events) < 2:
        return None
    (index, first), (_, following) = events[:2]
    box = first.get('bbox')
    if (first.get('direction') != 'U' or first.get('date') or first.get('day') or not box
            or box[1] > .1 or not following.get('date') or not following.get('bbox')
            or following['bbox'][1] <= box[3] or not any(
                d.get('input_index') == index and d['action']=='unresolved' and d.get('reason')=='missing_day'
                for d in decisions)):
        return None
    prior = previous()
    if not prior:
        return None
    meta = prior['page_record']
    if (meta.get('source_mismatch') or meta.get('parser_id') != 'movement_list'
            or meta['source_doc_json'] != record['source_doc_json']
            or int(meta['page_no']) + 1 != int(record['page_no'])):
        return None
    ready = [e for e in prior['entities'] if e['type']=='event' and event_pairing_status(e)=='READY']
    if not ready:
        return None
    last = max(ready, key=lambda e:e['value']['event_ts'])
    attrs = event_attributes(last)
    if (attrs['direction'] != 'E' or attrs['time'] >= first['time']
            or date.fromisoformat(attrs['date']) + timedelta(days=1) != date.fromisoformat(following['date'])
            or not any(b[1] > .8 for b in last['anchor'].get('boxes', []))
            or any(e['type']=='event' and event_attributes(e)['date']==attrs['date'] for e in page['entities'])):
        return None
    return dict(page=int(meta['page_no']), date=attrs['date'], entry=attrs['time'], exit=first['time'])
