"""Validate a blind, anonymous page inventory before comparison with Effective."""
from datetime import date
import json
from pathlib import Path
import re

from jsonschema import Draft202012Validator, FormatChecker

from core.integration.observation_contract import coordinates


def _unique(items):
    result = {}
    for key, value in items:
        if key in result:
            raise ValueError('duplicate_json_key')
        result[key] = value
    return result


def _check_day(row, months):
    if not row['date']:
        return
    day = date.fromisoformat(row['date'])
    if day.day != row['day']:
        raise ValueError('day_mismatch')
    digits = [int(n) for n in re.findall(r'\d+', row['date_raw'])]
    if day.day not in digits or (row['date_method']=='printed' and day.year not in digits):
        raise ValueError('missing_printed_date')
    if row['period_id'] and months.get(row['period_id']) != row['date'][:7]:
        raise ValueError('period_mismatch')
    if row['weekday']:
        label = row['weekday'].strip().lower()[:3]
        week = ('lun','mar','mer','gio','ven','sab','dom')
        if label in week and label != week[day.weekday()]:
            raise ValueError('weekday_mismatch')


def _check_box(item, parent=None):
    box = coordinates(item['bbox'], 4)
    if box and parent and not (parent[0] <= box[0] < box[2] <= parent[2]
                               and parent[1] <= box[1] < box[3] <= parent[3]):
        raise ValueError('outside_parent')


def _check_event(event, row, column, legend):
    if any(key not in legend for key in event['legend_ids']):
        raise ValueError('unknown_legend')
    if event['status'] != 'observed':
        return False
    if not row['date'] or not event['bbox'] or not row['bbox']:
        raise ValueError('missing_event_anchor')
    time = event['time_raw']
    if (time not in event['literal'] or not re.fullmatch(r'\d{1,2}[:.]?\d{2}',time)
            or re.sub(r'[:.]','',time).zfill(4) != event['time'].replace(':','')):
        raise ValueError('unproven_clock')
    method, sign = event['direction_method'], event['direction']
    if event['direction_raw'] and event['direction_raw'].upper() in ('E','U') and event['direction_raw'].upper()!=sign:
        raise ValueError('contradictory_marker')
    if column and column['role'] in ('E','U','other') and column['role'] != sign:
        raise ValueError('contradictory_column')
    if method == 'header' and (not column or column['role'] != sign or not column['heading'] or not column['bbox']):
        raise ValueError('missing_header')
    if method == 'explicit' and (event['direction_raw'] not in event['literal'] or
            event['direction_raw'].upper() not in (('E','ENTRATA') if sign=='E' else ('U','USCITA'))):
        raise ValueError('invalid_marker')
    keys = [legend[key] for key in event['legend_ids']]
    if method == 'legend' and not any(k['meaning']==('entry' if sign=='E' else 'exit')
                                      and k['symbol'] in event['literal'] for k in keys):
        raise ValueError('missing_legend_direction')
    if any(k['meaning'] in ('unknown','not_punch') or not k['bbox'] for k in keys):
        raise ValueError('uncertain_legend')
    if set(event['qualifiers']) - {k['symbol'] for k in keys}:
        raise ValueError('unresolved_qualifier')
    remaining = event['literal'].replace(time,'',1)
    if event['direction_raw']:
        remaining = remaining.replace(event['direction_raw'],'',1)
    for k in keys:
        remaining = remaining.replace(k['symbol'],'')
    if remaining.strip():
        raise ValueError('unaccounted_symbol')
    return True


def validate(raw, *, page_id, schema: Path):
    data = json.loads(raw, object_pairs_hook=_unique)
    rules = json.loads(schema.read_bytes())
    if rules.get('$id') != 'urn:nursind:review:visual-inventory:v1':
        raise ValueError('wrong_schema')
    validator = Draft202012Validator(rules, format_checker=FormatChecker())
    if not validator.is_valid(data) or data['page_id'] != page_id:
        raise ValueError('invalid_inventory_or_identity')
    known = {page_id}
    unresolved = set()

    def register(item, parent=None):
        if item['id'] in known:
            raise ValueError('duplicate_inventory_id')
        known.add(item['id'])
        _check_box(item, parent)

    for item in data['periods'] + data['legend']:
        register(item)
        if not item['bbox'] or item.get('meaning')=='unknown' or ('month' in item and not item['month']):
            unresolved.add(item['id'])
    months = {p['id']:p['month'] for p in data['periods']}
    legend = {k['id']:k for k in data['legend']}
    for table in data['tables']:
        register(table)
        columns = {c['index']:c for c in table['columns']}
        if [c['index'] for c in table['columns']] != list(range(1, len(columns)+1)):
            raise ValueError('missing_or_repeated_column')
        for col in columns.values():
            _check_box(col, table['bbox'])
        if table['layout']=='unknown' or not table['bbox'] or not table['rows']:
            unresolved.add(table['id'])
        for row in table['rows']:
            register(row, table['bbox'])
            _check_day(row, months)
            if row['state'] in ('partial','not_examined','unreadable','date_unresolved') or not row['bbox']:
                unresolved.add(row['id'])
            if row['period_id'] is not None and row['period_id'] not in months:
                raise ValueError('unknown_period')
            if table['layout']=='grid' and row['state']!='not_examined':
                if not columns or [c['column'] for c in row['cells']] != list(columns):
                    raise ValueError('incomplete_grid')
            if row['state']=='empty' and any(c['state']!='empty' for c in row['cells']):
                raise ValueError('invalid_empty_row')
            for cell in row['cells']:
                register(cell, row['bbox'])
                if cell['column'] is not None and cell['column'] not in columns:
                    raise ValueError('unknown_column')
                if cell['state'] in ('uncertain','unreadable','not_examined') or not cell['bbox']:
                    unresolved.add(cell['id'])
                for event in cell['events']:
                    register(event, cell['bbox'])
                    if not _check_event(event,row,columns.get(cell['column']),legend):
                        unresolved.add(event['id'])
    targets = {region['target'] for region in data['open_regions']}
    for region in data['open_regions']:
        _check_box(region)
    if targets-known or (unresolved and data['status']=='ok'):
        raise ValueError('unaccounted_region')
    return data
