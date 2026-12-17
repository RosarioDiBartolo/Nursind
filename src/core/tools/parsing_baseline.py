"""Read-only Parsed baseline against independent direct review observations.

The reference is silver data, not certified ground truth. Never use Effective
events, merge date resolutions, inferred directions or parser periods as labels.
"""
from collections import Counter
from datetime import date
from itertools import zip_longest
from pathlib import Path

from core.drive.io_json import write_json
from core.errors import PipelineError
from core.integration.observation_contract import normalize_observation
from core.integration.revision_values import event_attributes
from core.integration.review import select_lots
from core.pipeline.progress import progress_operation
from core.semantic.models import event_pairing_status
from core.semantic.publication import manifest, read_documents
from core.tools.parsing_failure_signals import diagnose_missing, signal_counts


EXCLUDED = frozenset({'EMPTY_VALID', 'NON_ATTENDANCE'})


def source_digest(page):
    return page.get('integration_context', {}).get('page', {}).get('source_digest')


def ready_keys(page):
    result = set()
    for entity in page['entities']:
        if entity['type'] == 'event' and event_pairing_status(entity) == 'READY':
            attrs = event_attributes(entity)
            result.add((attrs['date'], attrs['time'], attrs['direction']))
    return result


def independent_reference(review, positions=None):
    raw = [normalize_observation(item) for item in review.get('observations', ())]
    metadata = review.get('metadata') or {}
    inferred = {item['input_index'] for item in
                (metadata.get('direction_inference') or {}).get('events', ())}
    periods = {item['value'] for item in raw if item['type'] == 'period'}
    # Do not resolve a day from a scalar period if the review itself attests
    # a different month. Parser and Effective calendars are never consulted.
    months = periods | {item['date'][:7] for item in raw
                        if item['type'] == 'event' and item.get('date')}
    months |= {item['value'][:7] for item in raw if item['type'] == 'date'}
    keys, missing = set(), Counter()
    count = 0
    for index, item in enumerate(raw, 1):
        if item['type'] != 'event':
            continue
        count += 1
        full = item['date']
        if not full and len(periods) == 1 and len(months) == 1 and item['day']:
            try:
                full = date.fromisoformat(f"{next(iter(periods))}-{item['day']:02d}").isoformat()
            except ValueError:
                pass
        direction = item['direction'] if index not in inferred else None
        if not full or not direction:
            missing['incomplete_event'] += 1
            if not full:
                missing['date'] += 1
            if not direction:
                missing['direction'] += 1
            continue
        key = (full, item['time'], direction)
        keys.add(key)
        if positions is not None:
            positions.setdefault(key, []).append(item)
    return keys, count, dict(missing)


def compare_page(parsed, effective):
    record = parsed['page_record']
    state = record.get('quality_state') or 'UNKNOWN'
    keys = ready_keys(parsed)
    row = dict(page_ref=parsed['page_ref'], parser_state=state,
               parser_id=record.get('parser_id'), parser_ready_keys=len(keys),
               parser_excluded=state in EXCLUDED, reference_status='unreviewed',
               reference_class='unknown', classification_comparable=False,
               ai_event_occurrences=0, ai_complete_keys=0, matched_keys=0,
               missing_keys=0, parser_only_keys=None, incomplete_reference={},
               missing_events=[], parser_only_events=[], missing_diagnostics=[])
    if not effective or not source_digest(parsed) or source_digest(parsed) != source_digest(effective):
        row['reference_status'] = 'source_unverified'
        return row
    review = effective.get('ai_review')
    if not review:
        return row
    status = review.get('status') or 'unknown'
    row['reference_status'] = status
    if status not in ('ok', 'partial', 'truncated'):
        return row
    positions = {}
    reference, count, missing = independent_reference(review, positions)
    page_type = ((review.get('metadata') or {}).get('document_classification') or {}).get('page_type')
    row['ai_page_type'] = page_type
    row['ai_event_occurrences'] = count
    row['incomplete_reference'] = missing
    if count:
        row['reference_class'] = 'attendance_with_events'
        row['classification_comparable'] = True
    elif status == 'ok' and page_type in ('attendance', 'non_attendance'):
        row['reference_class'] = ('attendance_without_events' if page_type == 'attendance'
                                  else 'non_attendance')
        row['classification_comparable'] = True
    absent = reference - keys
    row.update(ai_complete_keys=len(reference), matched_keys=len(reference & keys),
               missing_keys=len(absent), missing_events=sorted(absent),
               missing_diagnostics=diagnose_missing(parsed, absent, positions))
    # Parser-only is a disagreement, not a proven false positive. Do not
    # compute it when the reference is partial, uncertain or incomplete.
    if status == 'ok' and not missing and (count or row['classification_comparable']):
        extra = keys - reference
        row.update(parser_only_keys=len(extra), parser_only_events=sorted(extra))
    return row


def summarize(rows):
    states, references, matrix, status = Counter(), Counter(), Counter(), Counter()
    missing_attrs, failure_signals, missing_by_state = Counter(), Counter(), Counter()
    signals_by_state = {}
    total = Counter()
    for row in rows:
        states[row['parser_state']] += 1
        references[row['reference_class']] += 1
        status[row['reference_status']] += 1
        total['pages'] += 1
        for field in ('parser_ready_keys', 'ai_event_occurrences', 'ai_complete_keys',
                      'matched_keys', 'missing_keys'):
            total[field] += row[field]
        missing_attrs.update(row['incomplete_reference'])
        signals = signal_counts([row])
        failure_signals.update(signals)
        missing_by_state[row['parser_state']] += row['missing_keys']
        signals_by_state.setdefault(row['parser_state'], Counter()).update(signals)
        if row['classification_comparable']:
            matrix[f"{row['parser_state']} -> {row['reference_class']}"] += 1
            total['classification_comparable_pages'] += 1
            if row['parser_excluded'] and row['reference_class'] == 'attendance_with_events':
                total['excluded_pages_with_ai_events'] += 1
            if not row['parser_excluded'] and row['reference_class'] in (
                    'attendance_without_events', 'non_attendance'):
                total['zero_event_reference_not_excluded'] += 1
        if row['parser_only_keys'] is not None:
            total['parser_only_comparable_pages'] += 1
            total['parser_only_keys'] += row['parser_only_keys']
    for field in ('pages', 'parser_ready_keys', 'ai_event_occurrences', 'ai_complete_keys',
                  'matched_keys', 'missing_keys', 'classification_comparable_pages',
                  'excluded_pages_with_ai_events', 'zero_event_reference_not_excluded',
                  'parser_only_comparable_pages', 'parser_only_keys'):
        total.setdefault(field, 0)
    denominator = total['ai_complete_keys']
    return dict(**total, reference_recall_pct=round(100 * total['matched_keys'] / denominator, 2)
                if denominator else None, parser_states=dict(states), reference_classes=dict(references),
                reference_statuses=dict(status), classification_matrix=dict(matrix),
                incomplete_reference=dict(missing_attrs), missing_failure_signals=dict(failure_signals),
                missing_by_parser_state=dict(missing_by_state),
                failure_signals_by_parser_state={state: dict(counts) for state, counts in signals_by_state.items()})


def audit_lot(root):
    parsed = manifest(root, 'parsed')
    effective = manifest(root, 'effective')
    if effective.get('parsed_generation') != parsed['generation']:
        raise ValueError('Effective non allineato alla generazione Parsed attiva')
    rows = []
    for left, right in zip_longest(read_documents(root, 'parsed', parsed),
                                  read_documents(root, 'effective', effective)):
        if left is None or right is None or left['document_id'] != right['document_id']:
            raise ValueError('Inventari canonici Parsed ed Effective discordanti')
        refs = {page['page_ref']: page for page in right['pages']}
        for page in left['pages']:
            rows.append(compare_page(page, refs.get(page['page_ref'])))
    if any(manifest(root, stage)['generation'] != info['generation']
           for stage, info in (('parsed', parsed), ('effective', effective))):
        raise ValueError('Generazione cambiata durante il benchmark')
    return dict(parsed_generation=parsed['generation'], effective_generation=effective['generation'],
                summary=summarize(rows), pages=rows)


def audit_run(run, lots, out):
    run, out = Path(run).resolve(), Path(out).resolve()
    if out == run or run in out.parents or any(p.casefold() == 'artifacts' for p in out.parts):
        raise ValueError('Output obbligatoriamente esterno alla run operativa e agli artifacts')
    if out.exists():
        raise ValueError('Il report esiste gia: scegliere un nuovo percorso')
    results, errors = {}, {}
    roots = select_lots(run, lots)
    with progress_operation('Benchmark Parsed | riferimento AI', total=len(roots)) as progress:
        for lot, root in roots.items():
            progress.set_activity(lot)
            try:
                results[lot] = audit_lot(root)
            except (PipelineError, ValueError, KeyError, TypeError, OSError, RuntimeError) as exc:
                errors[lot] = str(exc)
            finally:
                progress.advance()
        status = 'failed' if not results else 'partial' if errors else 'success'
        total = summarize(row for result in results.values() for row in result['pages'])
        payload = dict(schema_version=1, status=status, scope='direct_ai_silver_reference',
                       run=str(run), total=total, lots=results, errors=errors)
        write_json(str(out), payload)
        progress.finish(status=status, details=f'lotti={len(results)} | errori={len(errors)}')
    return dict(status=status, total=total, report=str(out),
                lots={lot: result['summary'] for lot, result in results.items()}, errors=errors)
