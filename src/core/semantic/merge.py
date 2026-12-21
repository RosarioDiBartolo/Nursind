"""Deterministic materialization of accepted integrations, never editing parser entities."""
from collections import defaultdict, Counter
import json
from hashlib import sha256
from datetime import date
from functools import partial

from core.drive.io_json import load_json
from core.pipeline.completion import track_progress
from core.pipeline.progress import progress_operation, current_operation
from core.integration.service import HISTORY, reconcile, canonical_views
from core.integration.validation import event_minute
from core.integration.revision_engine import is_entity_revision, revision_sources, apply_revisions
from core.integration.observation_matching import reconcile_page, revision_proposals
from core.integration.revision_integrity import enforce_integrity
from core.integration.page_revisions import is_page_revision, reconcile_page_revisions, page_quality
from core.integration.observations import is_observation, reconcile_observations
from core.parsing import calendar_dow
from core.pipeline.fingerprints import fingerprint
from core.pipeline.task_store import run_lease
from core.semantic.ai_quality import POLICY as AI_GAP_POLICY, reassess
from core.semantic.page_state import refresh_state, apply_page_revision, functional_state
from core.semantic.quality_report import snapshot, final_report
from core.semantic.manual_gap_review import REVIEWS, load_reviews, apply_page
from core.semantic.diagnostics import POLICY as DIAGNOSTIC_POLICY, diagnostics_report
from core.semantic.diagnostic_publication import refresh_report
from core.semantic.gap_resolution import anchor_for, resolve_page, spatial_status
from core.semantic.gap_summary import VERSION as SUMMARY_VERSION
from core.semantic.delivery_gaps import revision as delivery_revision
from core.semantic.models import Entity, Gap, Provenance, SpatialAnchor, entity_id
from dataclasses import asdict, replace
from core.semantic.publication import manifest, read_documents, publish, generation, expected_files
from core.semantic.source import current_parsed, parser_lock
from core.semantic.generation_storage import PROTOCOL, receipt_files, verify_generation, publish_generation, generation_identity
from core.integration.ai_review_state import INPUT as AI_INPUT, review_metadata, review_lock, review_has_issues

# Bump when materialization or gap reconciliation semantics change.
MERGE_ALGORITHM = 21


def history_revision(root):
    path = root/HISTORY
    history = load_json(str(path)) if path.exists() else []
    return fingerprint(history)


def effective_inputs_match(info, parsed, history, *, root=None):
    """Versioned freshness predicate shared by consumers and Inspector."""
    expected = _merge_metadata(parsed, history, review_metadata(root) if root is not None else None)
    if root is not None and ((root / REVIEWS).is_file() or 'manual_gap_revision' in info):
        expected['manual_gap_revision'] = fingerprint(load_reviews(root))
    return _matches_metadata(info, expected)


def _merge_metadata(parsed, history, ai):
    metadata = dict(parsed_generation=parsed['generation'], parser_revision=parsed['parser_revision'],
                    history_revision=history, merge_algorithm=MERGE_ALGORITHM)
    if ai is not None:
        metadata.update(ai_review=ai, ai_gap_policy=AI_GAP_POLICY)
    return metadata


def _matches_metadata(info, expected):
    return all(info.get(k) == expected.get(k) for k in expected.keys() | {'ai_review', 'ai_gap_policy'})


def _materialize(page, item, *, documentary=False):
    ref = page['page_ref']
    entities = {e['id']:e for e in page['entities']}
    origin = item.get('source_origin','ai_integration')
    if origin not in {'ai_integration','manual_integration'} and not (documentary and origin=='parser'):
        raise ValueError(f'Unsupported integration origin: {origin}')
    iid = item.get('proposal_id') or fingerprint([ref,item['target'],item['date'],item.get('time'),item.get('direction')])
    provenance = Provenance(origin,integration_id=iid,base_revision=item['revision'])
    anchor = anchor_for(page,item)

    def add(kind,key,value,parent=ref,location=SpatialAnchor()):
        e = Entity(entity_id(ref,kind,key),kind,ref,parent,value,provenance,location).as_json()
        if e['id'] not in entities:
            entities[e['id']] = e
            page['entities'].append(e)
        return e['id']

    if item['kind']=='period':
        y,m = map(int,item['date'].split('-'))
        value = {'year':y,'month':m}
        if item.get('manual_page_period') is True:
            value['source'] = 'manual_page_period'
        add('period','page',value,location=anchor)
        return
    line = item['line']
    # For new supporting entities the source event locates the row, not
    # the exact printed date. Never alter already published parser entities.
    inherited = replace(anchor, method='inherited_event') if anchor.boxes or anchor.point else SpatialAnchor()
    row = add('daily_row',line,{'line':line,'evidence':{}},location=anchor if item['kind']=='date' else inherited)
    add('date',[line,item['date']],{'date':item['date'],'line_id':line},row,
        anchor if item['kind']=='date' else inherited)
    if item['kind']=='event':
        record = page['page_record']
        eid = f"{ref}:integration:{item['target']}"
        value = {k:record.get(k) for k in ('source_doc_json','source_file_id','source_file_name','source_employee','source_drive_path','source_file_link')}
        value.update(event_id=eid,source_event_ref=eid,source_origin=origin,parser_id=origin,
            source_page_no=record['page_no'],source_line_id=line,source_line_no=item.get('evidence',{}).get('line_no'),
            event_ts=event_minute(item)+':00',dow=calendar_dow(date.fromisoformat(item['date'])),
            event_time_hhmm=item['time'],event_kind=item['direction'],event_raw=item.get('evidence',{}).get('text') or item['time'])
        ident = add('event',eid,value,row,anchor)
        if item.get('derived_from_period'):
            entity = entities[ident]
            entity['derived_from_period'] = item['derived_from_period']
            entity['attribute_provenance'] = {
                'date': {'origin':origin,'integration_id':item['derived_from_period'],'method':'manual_period_and_day'},
                'time': {'origin':'parser','method':'documentary_candidate'},
                'direction': {'origin':'parser','method':'documentary_candidate'}}


def merge_page(page, view, items, *, documentary=False):
    """Copy only mutable portions; parser entities/layout remain read-only."""
    page = {**page, 'quality': dict(page['quality']), 'page_record': dict(page['page_record'])}
    page['quality'].setdefault('parsed_state', functional_state(page))
    entity_revisions = [i for i in items if is_entity_revision(i)]
    revisions = [i for i in items if is_page_revision(i)]
    observations = [i for i in items if is_observation(i)]
    items = [i for i in items if not is_page_revision(i) and not is_observation(i) and not is_entity_revision(i)]
    active = [i for i in items if i['status']=='active']
    recovered = False
    if items:
        page['entities'] = list(page['entities'])
        page['gaps'] = [dict(gap) for gap in page['gaps']]
        materialize = partial(_materialize, documentary=True) if documentary else _materialize
        for item in sorted(active,key=lambda i:({'period':0,'date':1,'event':2}[i['kind']],i['target'])):
            materialize(page,item)
        known_targets = {g.get('integration_target') for g in page['gaps']}
        for item in items:
            if item['target'] in known_targets or item['status']=='active':
                continue
            page['gaps'].append(asdict(Gap(entity_id(page['page_ref'],'gap',item['target']),
                page['page_ref'], 'unresolved_'+item['kind'],None,page['page_ref'],
                'historical_integration',SpatialAnchor(),item['revision'],False,
                integration_target=item['target'])))
            known_targets.add(item['target'])
        _, recovered = resolve_page(view, page['gaps'], items, page)
    page, _ = apply_revisions(page, entity_revisions, observations, view)
    if entity_revisions:
        recovered = False
    quality = page_quality(page['quality']['parser'], recovered, revisions)
    page['quality'].update(quality)
    if quality['effective_state'] != quality['parser_state'] or quality['state_revision']:
        page['page_record'].update(quality_state=quality['effective_state'],
                                   review_required=not quality['effective_complete'])
    page['quality']['integration_anchors'] = dict(Counter(
        spatial_status(e['anchor']) for e in page['entities'] if e['provenance']['origin'] != 'parser'))
    page['quality']['active_integrations'] = len(active)
    if observations:
        evaluated = reconcile_page(observations, page['entities'], view)
        page['observations'] = [i for i in evaluated if i.get('type') != 'page']
        page['agent_reviews'] = [i for i in evaluated if i.get('type') == 'page']
        page['revision_proposals'] = revision_proposals(page['observations'],page['entities'])
    if items or entity_revisions or page["gaps"]:
        reassess(page, [])
    page['page_record']['events_extracted'] = sum(e['type']=='event' and not e.get('excluded') for e in page['entities'])
    for item in items:
        if item['status'] == 'conflicting':
            from core.semantic.page_state import issue_gap
            gap = issue_gap(page, 'historical_conflict', item['target'])
            if not any(g['gap_id'] == gap['gap_id'] for g in page['gaps']):
                page['gaps'].append(gap)
    return apply_page_revision(refresh_state(page))


def _by_page(entries):
    grouped = defaultdict(list)
    for item in entries:
        grouped[item['page_ref']].append(item)
    return grouped


def _verified_json(folder, relative, checksums):
    data = (folder / relative).read_bytes()
    if sha256(data).hexdigest() != checksums[relative]:
        raise ValueError(f'Corrupt reused semantic file: {folder / relative}')
    return json.loads(data)


def merge_documents(documents, history, *, parsed, previous=None, previous_folder=None, baseline=None,
                    previous_report=None, checksums=None, defer_diagnostics=False, defer_report=False):
    """Reconcile globally; reuse documents and pages with identical semantic inputs."""
    if baseline is None and not defer_report:
        baseline = snapshot(p for doc in documents for p in doc['pages'])
    views = canonical_views(documents)
    entries = (reconcile(views, history) + reconcile_page_revisions(views, history)
               + reconcile_observations(views, history) + revision_sources(views, history))
    by_page = _by_page(entries)
    old_by_page = _by_page(previous_report['history']) if previous_report else {}
    previous_inputs = previous.get('merge_inputs', {}) if previous else {}
    same_parser = bool(previous and previous.get('merge_algorithm') == MERGE_ALGORITHM
                       and previous['parsed_generation'] == parsed['generation'])
    docs, inputs, reuse = [], {}, {}
    affected = 0
    for doc in track_progress(documents, total=len(documents), stage='Merge Integrations | documenti interessati'):
        key = doc['document_id']
        relevant = [item for p in doc['pages'] for item in by_page[p['page_ref']]]
        identity = fingerprint([MERGE_ALGORITHM, parsed['document_hashes'][key], relevant])
        inputs[key] = identity
        internal=any(is_entity_revision(i) for i in history)
        identical = not internal and previous_inputs.get(key) == identity
        if identical:
            reuse[key] = previous['document_hashes'][key]
        # An unchanged historical page can be reused even if another page
        # in the same document received new integrations.
        reused_pages = {p['page_ref'] for p in doc['pages']
                        if not internal and by_page[p['page_ref']] and (identical or (
                            same_parser and key in previous_inputs and
                            by_page[p['page_ref']] == old_by_page.get(p['page_ref'], [])))}
        old_pages = {}
        if reused_pages:
            relative = 'docs/' + fingerprint(key) + '.json'
            effective = _verified_json(previous_folder, relative, checksums)
            if effective['document_id'] != key:
                raise ValueError('Reused document identity mismatch')
            old_pages = {p['page_ref']: p for p in effective['pages']}
        pages = []
        for page in doc['pages']:
            ref = page['page_ref']
            if ref in reused_pages:
                pages.append(old_pages[ref])
            else:
                items = by_page[ref]
                affected += bool(items or old_by_page.get(ref))
                pages.append(merge_page(page, views[ref], items))
        docs.append({**doc, 'pages': pages})
    if any(is_entity_revision(i) for i in history):
        originals={p['page_ref']:p for d in documents for p in d['pages']}
        docs=enforce_integrity(docs,by_page,lambda ref,items:merge_page(originals[ref],views[ref],items))
    if defer_report:
        return docs, {}, inputs, reuse, affected
    pages = [p for d in docs for p in d['pages']]
    revision_results={i['revision_id']:i for p in pages for i in p.get('entity_revisions',[])}
    entries=[revision_results.get(i.get('revision_id'),i) if is_entity_revision(i) else i for i in entries]
    report = {'counts':dict(Counter(i['status'] for i in entries)), 'history':entries,
              **_quality_report(pages), **final_report(pages, baseline)}
    if not defer_diagnostics:
        report['diagnostics'] = diagnostics_report(pages, report)
    return docs, report, inputs, reuse, affected


def _quality_report(pages):
    return {'total_pages':len(pages), 'effective_complete':sum(p['quality']['effective_complete'] for p in pages),
              'integration_anchors':dict(Counter(spatial_status(e['anchor']) for p in pages for e in p['entities'] if e['provenance']['origin'] != 'parser')),
              'gap_states':dict(Counter(g['status'] for p in pages for g in p['gaps']))}

def _merge_integrations(root):
    progress = current_operation()
    progress.phase('Merge Integrations | acquisizione lock artefatti')
    with run_lease(parser_lock(root)):
        progress.phase('Merge Integrations | verifica revisione e lettura storico')
        parsed = current_parsed(root)
        path = root/HISTORY
        history = load_json(str(path)) if path.exists() else []
        ai = review_metadata(root)
        metadata = _merge_metadata(parsed, fingerprint(history), ai)
        previous = manifest(root,'effective') if (root/'effective/run_manifest.json').is_file() else None
        manual = load_reviews(root)
        if (root / REVIEWS).is_file() or (previous and 'manual_gap_revision' in previous):
            metadata['manual_gap_revision'] = fingerprint(manual)
        previous_folder, previous_report, checksums = None, None, None
        if (previous and previous.get('publication_protocol') == PROTOCOL
                and previous.get('merge_algorithm') == MERGE_ALGORITHM):
            previous_folder = generation(root,'effective',previous)
            checksums = receipt_files(previous_folder, previous, expected_files(previous))
            previous_report = _verified_json(previous_folder, 'merge_report.json', checksums)
            # Bind the reused input map and document hashes to the published ID.
            old_metadata = {k:v for k,v in previous.items() if k not in
                            {'schema_version','stage','generation','document_hashes','publication_protocol'}}
            if generation_identity(['effective', previous['document_hashes'], old_metadata, previous_report]) != previous['generation']:
                raise ValueError('Corrupt effective generation manifest')
            if _matches_metadata(previous, metadata):
                # Still validate source and effective receipts; never trust a
                # matching manifest alone to hide damaged immutable artifacts.
                if parsed.get('publication_protocol') == PROTOCOL:
                    parsed_metadata = {k:v for k,v in parsed.items() if k not in
                        {'schema_version','stage','generation','document_hashes','publication_protocol'}}
                    if generation_identity(['parsed', parsed['document_hashes'], parsed_metadata, None]) != parsed['generation']:
                        raise ValueError('Corrupt parsed generation manifest')
                    verify_generation(generation(root,'parsed',parsed), parsed, expected_files(parsed))
                else:
                    list(read_documents(root,'parsed',parsed))
                if (previous_report.get('diagnostics', {}).get('policy') != DIAGNOSTIC_POLICY
                        or previous.get('gap_summary_version') != SUMMARY_VERSION
                        or previous.get('delivery_revision') != delivery_revision(root)):
                    result = refresh_report(root, previous, previous_folder, checksums, old_metadata, previous_report)
                    progress.finish(status='partial' if previous_report['counts'].get('conflicting') or review_has_issues(previous_report) else 'success',
                        details=f"diagnostica aggiornata | pagine={previous_report['total_pages']} | documenti riusati={len(previous['document_hashes'])} | output={root/'effective/run_manifest.json'}")
                    return result
                def forbidden(_):
                    raise ValueError('Published effective generation missing completion receipt')
                publish_generation(root,'effective',previous,expected_files(previous),forbidden)
                from core.explorer.index_store import publish_index
                publish_index(root, previous, report=previous_report)
                progress.finish(status='partial' if previous_report['counts'].get('conflicting') or review_has_issues(previous_report) else 'success',
                    details=f"generazione invariata | documenti riusati={len(previous['document_hashes'])} | output={root/'effective/run_manifest.json'}")
                return previous
        # A previous AI overlay is not a parser/history baseline for incremental replay.
        if (ai is not None or previous and previous.get('ai_review') or manual
                or previous_report and previous_report.get('gap_states', {}).get('MANUAL_CLOSED')):
            previous_folder = None
        originals = list(read_documents(root,'parsed',parsed))
        progress.phase('Merge Integrations | inventario lacune Parsed')
        baseline = snapshot(p for doc in originals for p in doc['pages'])
        docs, report, inputs, reuse, affected = merge_documents(
            originals, history, parsed=parsed, baseline=baseline,
            previous=previous if previous_folder else None, previous_folder=previous_folder,
            previous_report=previous_report, checksums=checksums, defer_diagnostics=ai is not None)
        del originals
        if ai is not None:
            from core.integration.ai_review_materialization import merge_ai_documents
            progress.phase('AI Review | associazione eventi e controllo collisioni')
            docs, ai_report = merge_ai_documents(docs, load_json(str(root / AI_INPUT)))
            progress.phase('Merge Integrations | verifica lacune e qualità finali')
            pages = [p for doc in docs for p in doc['pages']]
            report.update(_quality_report(pages))
            report.update(final_report(pages, baseline))
            report['ai_review'] = ai_report
            report['diagnostics'] = diagnostics_report(pages, report)
            reuse = {}
        if manual:
            progress.phase('Merge Integrations | chiusure manuali delle lacune')
            docs = [dict(doc, pages=[apply_page(p, manual.get(p['page_ref'])) for p in doc['pages']])
                    for doc in docs]
            pages = [p for doc in docs for p in doc['pages']]
            report.update(_quality_report(pages))
            report.update(final_report(pages, baseline))
            report['diagnostics'] = diagnostics_report(pages, report)
            reuse = {}
        if ai is not None:
            from core.semantic.event_coverage import page_coverage
            report['event_coverage_by_page'] = {}
            for doc in docs:
                for page in doc['pages']:
                    if page.get('ai_review') is not None:
                        coverage = page_coverage(page)
                        report['event_coverage_by_page'][page['page_ref']] = {
                            k:coverage[k] for k in ('review_status', 'observed_ai', 'represented',
                                                    'not_recovered', 'not_recovered_reasons')}
        result = publish(root,'effective',docs,{**metadata,'merge_inputs':inputs},report,reuse=reuse)
        progress.finish(status='partial' if report['counts'].get('conflicting') or review_has_issues(report) else 'success',
            details=f"pagine={report['total_pages']} | pagine integrate ricalcolate={affected} | documenti riusati={len(reuse)} | integrazioni={report['counts']} | lacune={report['gap_states']} | output={root/'effective/run_manifest.json'}")
        return result


def merge_integrations(root):
    with progress_operation(f'Merge Integrations | {root}'), run_lease(review_lock(root)):
        result = _merge_integrations(root)
        return result
