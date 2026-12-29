"""Local-only review view and v2 diagnostic projection. No transport or writes."""
from hashlib import sha256
from io import BytesIO

from PIL import Image

from core.integration.observation_contract import coordinates, normalize_observation
from core.integration.visual_inventory import validate
from core.pipeline.fingerprints import fingerprint
from core.tools.review_campaign_exclusion import physical_identity


def masked_view(image, *, allowed, required, prohibited):
    """Copy only approved pixels. Reject any clipped evidence or PII overlap."""
    for box in [*allowed,*required,*prohibited]:
        if (len(box)!=4 or not all(type(v) is int for v in box)
                or not 0 <= box[0] < box[2] <= image.width
                or not 0 <= box[1] < box[3] <= image.height):
            raise ValueError('invalid_mask_box')
    if not required or not allowed or not prohibited:
        raise ValueError('unverified_mask')
    mask = Image.new('L', image.size, 0)
    for box in allowed:
        mask.paste(255,tuple(box))
    if (any(mask.crop(box).getextrema()[0] != 255 for box in required)
            or any(mask.crop(box).getextrema()[1] != 0 for box in prohibited)):
        raise ValueError('mask_conflict')
    output = Image.new('RGB', image.size, 'white')
    output.paste(image.convert('RGB'),mask=mask)
    buf = BytesIO()
    output.save(buf,format='PNG')
    return buf.getvalue()


def prepare_view(history, assignments, *, page_id, source, allowed, required, prohibited):
    """Caller owns the exclusive reservation and supplies the trusted pixel map."""
    if not assignments or len({physical_identity(a) for a in assignments}) != 1:
        raise ValueError('inconsistent_page')
    history.require_admitted(assignments, operation='review_export')
    image = masked_view(source(), allowed=allowed, required=required, prohibited=prohibited)
    return dict(page_id=page_id, image_sha256=sha256(image).hexdigest(),
                assignment_sha256=fingerprint(assignments)), image


def project(raw, *, schema, receipt, assignments, source, artifact):
    """Keep ambiguous signs local. This output is never a direct import payload."""
    if (not assignments or receipt['assignment_sha256'] != fingerprint(assignments)
            or not physical_identity(assignments[0])
            or len({physical_identity(a) for a in assignments}) != 1):
        raise ValueError('stale_assignment')
    data = validate(raw,page_id=receipt['page_id'], schema=schema)
    observations, ids, held = [], [], []
    def add(item, **fields):
        value = dict(fields,bbox=coordinates(item['bbox'],4))
        normalize_observation(value)
        observations.append(value)
        ids.append(item['id'])

    for period in data['periods']:
        if period['month'] and period['bbox']:
            add(period,type='period',value=period['month'])
    rows = [r for t in data['tables'] for r in t['rows']]
    blocked = {r['target'] for r in data['open_regions']}
    for table in data['tables']:
        for row in table['rows']:
            if row['date_method']=='printed' and row['id'] not in blocked:
                add(row,type='date',value=row['date'])
            elif row['day'] and row['date_raw']:
                add(row,type='daily_row',day=row['day'])
            for cell in row['cells']:
                for event in cell['events']:
                    targets = {data['page_id'],table['id'],row['id'],cell['id'],event['id'],
                               row['period_id'],*event['legend_ids']}
                    if (event['status'] != 'observed' or cell['state'] != 'punch'
                            or not table['bbox'] or table['layout']=='unknown'
                            or not cell['bbox'] or blocked.intersection(targets)):
                        held.append(event['id'])
                    else:
                        add(event,type='event',day=row['day'],date=row['date'],
                            time=event['time'],direction=event['direction'])
    coverage = dict(tables=len(data['tables']),rows=len(rows),cells=sum(len(r['cells']) for r in rows),
                    empty_rows=sum(r['state']=='empty' for r in rows),
                    observed_events=sum(o['type']=='event' for o in observations),
                    open_occurrences=len(held), open_regions=len(data['open_regions']),
                    status='PARTIAL' if held or data['status']=='partial' else 'UNKNOWN')
    metadata = dict(diagnostic_only=True, document_classification=data['classification'],
                    visual_inventory=dict(page_id=data['page_id'], artifact=artifact,
                                          observation_ids_in_order=ids, held_occurrences=held,
                                          coverage=coverage))
    # Each alias uses its own parser revision and routing, never a repeated page_ref
    # in a shared v2 envelope. The coordinator retains the assignment ledger.
    return [dict(schema='nursind.observations.v2',source=source,pages=[dict(
        page_ref=a['page_ref'],revision=a['revision'],source_digest=a['source_digest'],
        status='partial' if held else data['status'],observations=observations,metadata=metadata)])
        for a in assignments]
