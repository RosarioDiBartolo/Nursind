"""Read-only comparison of current page projections and published delivery reports."""
from collections import Counter
import csv
from functools import lru_cache

from core.explorer.storage import file_version
from core.tools.consegna.coverage import lot_name


def ready_keys(layer):
    if layer is None:
        return None
    return Counter((i['detail']['value'].get('event_ts'), i['detail']['value'].get('event_kind'))
                   for i in layer['items'] if i['kind'] == 'semantic_event'
                   and i.get('pairing_status') == 'READY')


def compare_layers(semantic):
    parsed, effective = (ready_keys(semantic.get(stage)) for stage in ('parsed', 'effective'))
    if parsed is None or effective is None:
        return None
    return dict(parsed=sum(parsed.values()), effective=sum(effective.values()),
                added=sum((effective-parsed).values()), removed=sum((parsed-effective).values()))


@lru_cache(maxsize=32)
def _inventory(path, version):
    with path.open(encoding='utf-8-sig', newline='') as stream:
        rows = list(csv.DictReader(stream))
    if file_version(path) != version:
        raise ValueError('Delivery report changed during read')
    by_id = {}
    for row in rows:
        key = row.get('lotto'), row.get('id')
        if key in by_id:
            by_id[key] = None  # ambiguous identity; never guess
        else:
            by_id[key] = row
    return by_id


def _read(path):
    stamp = file_version(path)
    return _inventory(path, stamp) if stamp is not None else None


def _integer(row, name):
    try:
        return int(row[name])
    except (KeyError, ValueError, TypeError):
        return None


def delivery_comparison(block, root, fid, number, *, parsed_total, effective_total, selected):
    """Match actual delivery file IDs and page lists; legacy CSVs may lack page detail.

    Delivery coverage records document counts, not exact delivered punch identities.
    Never interpret matching totals as proof of matching individual punches.
    """
    if not fid:
        return []
    results = []
    for path in sorted(block.glob('*/*/copertura_file.csv')):
        key = lot_name(path.parent.name, root), fid
        try:
            inventory = _read(path)
            row = (inventory or {}).get(key)
            if row is None:
                continue
            gaps = _read(path.with_name('lacune_file.csv'))
            flagged = None
            if gaps is not None:
                issue = gaps.get(key)
                if key not in gaps:
                    flagged = False
                elif issue is not None and 'pagine_da_rivedere' in issue:
                    flagged = str(number) in {x.strip() for x in issue['pagine_da_rivedere'].split(',')}
            delivered_parsed = _integer(row, 'eventi_parser')
            delivered_effective = _integer(row, 'eventi')
            filtered = _integer(row, 'mezzanotte_filtrate')
            changed = []
            if parsed_total is not None and delivered_parsed is not None and parsed_total != delivered_parsed:
                changed.append('parsed_count')
            if effective_total is not None and delivered_effective is not None and effective_total != delivered_effective:
                changed.append('effective_count')
            if flagged is not None and selected is not None and flagged != selected:
                changed.append('page_gap')
            results.append(dict(delivery=path.parent.parent.name, group=path.parent.name,
                                parsed=delivered_parsed, effective=delivered_effective,
                                filtered=filtered, page_flagged=flagged, differences=changed))
        except (OSError, ValueError, csv.Error):
            results.append(dict(delivery=path.parent.parent.name, group=path.parent.name,
                                unavailable=True, differences=[]))
    return results
