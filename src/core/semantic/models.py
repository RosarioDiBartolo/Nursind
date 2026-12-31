"""Canonical entities and structural validation shared by parsing and integration."""
from dataclasses import asdict, dataclass, field
from typing import Any

from core.pipeline.fingerprints import fingerprint

SCHEMA_VERSION = 1
CLOSED = frozenset({'COMPLETE', 'EMPTY_VALID', 'NON_ATTENDANCE'})


def entity_id(page_ref, kind, key):
    return f'{kind}:{fingerprint([page_ref, kind, key])}'


@dataclass(frozen=True)
class Provenance:
    origin: str
    parser_version: str | None = None
    parser_run_id: str | None = None
    code_fingerprint: str | None = None
    integration_id: str | None = None
    base_revision: str | None = None


@dataclass(frozen=True)
class SpatialAnchor:
    layout_revision: str | None = None
    line_ids: tuple = ()
    word_indices: tuple = ()
    boxes: tuple = ()
    point: tuple | None = None
    method: str = 'none'


@dataclass(frozen=True)
class Entity:
    id: str
    type: str
    page_ref: str
    parent_id: str
    value: dict[str, Any]
    provenance: Provenance
    anchor: SpatialAnchor = field(default_factory=SpatialAnchor)

    def as_json(self):
        return asdict(self)


@dataclass(frozen=True)
class Gap:
    gap_id: str
    page_ref: str
    type: str
    target_id: str | None
    parent_id: str | None
    reason: str
    anchor: SpatialAnchor
    base_revision: str
    reviewable: bool
    depends_on: tuple = ()
    status: str = 'OPEN'
    integration_target: str | None = None


@dataclass
class ParsedDocument:
    document_id: str
    source_digest: str | None
    pages: list
    schema_version: int = SCHEMA_VERSION


def _verified_documentary_date(page, event, evidence):
    """Reconstruct the original entity and require the exact applied date revision."""
    from core.integration.revision_values import revise_event
    from core.pipeline.fingerprints import fingerprint
    from core.workspace.composition import DOCUMENTARY_DATE

    original = event.get('base_value') or {}
    entries = [r for r in page.get('entity_revisions', ()) if r.get('schema') == DOCUMENTARY_DATE
               and r.get('target_id') == event['id'] and r.get('status') == 'active']
    if (len(entries) != 1 or original.get('event_ts') != evidence['timestamp']
            or original.get('event_kind') != evidence['direction']):
        return False
    entry, = entries
    day = event['value'].get('date')
    if (entry.get('action') != 'UPDATE' or not day or day[:7] != evidence['timestamp'][:7]
            or entry.get('changes') != {'date': day} or entry.get('page_ref') != page['page_ref']
            or entry.get('source_digest') != evidence['pdf_anchor']['source_digest']
            or entry.get('documentary_packet') != event['provenance']['integration_id']
            or entry.get('source_origin') != 'ai_integration' or not entry.get('review_source_id')):
        return False
    initial = {k: v for k, v in event.items() if k not in ('base_value', 'attribute_provenance', 'revision_ids')}
    initial.update(value=original, parent_id=page['page_ref'])
    if fingerprint(initial) != entry.get('expected_entity'):
        return False
    replay = revise_event(initial, entry, page['integration_context'])
    rows = {e['parent_id'] for e in page['entities'] if e['type'] == 'date' and e['value'].get('date') == day}
    if len(rows) == 1:
        replay['parent_id'], = rows
        replay['value']['daily_row_id'] = replay['parent_id']
    return replay == event


def validate_document(doc):
    """Reject dangling or cross-page relations, duplicate ids and cycles."""
    seen = {doc['document_id']}
    for page in doc['pages']:
        ref = page['page_ref']
        if ref in seen:
            raise ValueError(f'Duplicate page: {ref}')
        seen.add(ref)
        entities = {e['id']: e for e in page['entities']}
        if len(entities) != len(page['entities']) or seen.intersection(entities):
            raise ValueError(f'Duplicate entity: {ref}')
        seen.update(entities)
        for e in entities.values():
            if e['page_ref'] != ref or e['provenance']['origin'] not in {'parser','ai_integration','manual_integration','documentary_verified'}:
                raise ValueError(f'Invalid entity provenance or page: {e["id"]}')
            if e['provenance']['origin'] == 'documentary_verified':
                from core.workspace.documentary_additions import validate_item
                item = e.get('documentary_evidence', {})
                validate_item(item)
                if (e['type'] != 'event' or item['pdf_anchor']['source_digest'] != page['page_record'].get('source_digest')
                        or item['pdf_anchor']['page'] != int(page['page_record']['page_no'])
                        or e['anchor'].get('layout_revision') or e['anchor'].get('word_indices')
                        or e['value']['event_kind'] != item['direction']
                        or (e['value']['event_ts'] != item['timestamp']
                            and not _verified_documentary_date(page, e, item))):
                    raise ValueError('Invalid documentary entity binding')
            parent = e['parent_id']
            expected = {'event':'daily_row','date':'daily_row','column':'table'}.get(e['type'])
            # A punch can be recognized before its daily row is resolved.
            unassigned_event = e['type'] == 'event' and parent == ref
            if unassigned_event and e['value'].get('daily_row_id') is not None:
                raise ValueError(f'Unassigned event has daily row: {e["id"]}')
            if expected and not unassigned_event and (parent not in entities or entities[parent]['type'] != expected):
                raise ValueError(f'Invalid parent type: {e["id"]}')
            visited = {e['id']}
            while parent != ref:
                if parent not in entities or parent in visited:
                    raise ValueError(f'Invalid parent: {e["id"]}')
                visited.add(parent)
                parent = entities[parent]['parent_id']
    return doc


def event_extraction_status(entity):
    value = entity['value']
    return value.get('extraction_status') or (
        'RESOLVED' if value.get('event_time_hhmm') and value.get('event_kind') in {'E', 'U'} else 'UNRESOLVED')


def event_pairing_status(entity):
    """Independent eligibility for downstream pairing; no guessed date or row."""
    value = entity['value']
    if entity.get('excluded'):
        return 'EXCLUDED'
    if event_extraction_status(entity) != 'RESOLVED':
        return 'UNRESOLVED_EXTRACTION'
    if not value.get('event_ts'):
        return 'UNRESOLVED_DATE'
    return value.get('pairing_status') or 'READY'
