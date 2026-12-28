"""Read-only aggregation of an explicitly pinned discovery journal and projections."""
from collections import Counter, defaultdict
from contextlib import closing
import json
import logging
from pathlib import Path
import re

from core.drive.io_json import write_json
from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation
from core.workspace.canonical_page_state import stored_page_state
from core.workspace.global_parser_replay import ro, revision, unpack
from core.workspace.page_state_storage import enabled, source_history, archive_history, history_context

logger = logging.getLogger(__name__)


def gap_categories(row, totals):
    """Stored reasons/items only; retain page counts separately from occurrences."""
    result={}
    for field in ('residual_gaps','gap_evidence'):
        value=row.get(field)
        if not isinstance(value,list):
            totals[field]['unavailable_pages']+=1
            continue
        totals[field]['available_pages']+=1
        totals[field]['records']+=len(value)
        categories=Counter()
        for item in value:
            if not isinstance(item,dict):
                categories['UNAVAILABLE']+=1
                continue
            if field=='residual_gaps':
                values=str(item.get('reason') or '').split(';')
            else:
                values=[f"{item.get('type','UNAVAILABLE')}:{item.get('status','UNAVAILABLE')}"]
            for label in values:
                label=label.strip()
                categories[label if re.fullmatch(r'[A-Za-z0-9_:.-]{1,128}',label) else 'UNAVAILABLE']+=1
        for label,count in categories.items():
            totals[field]['occurrences:'+label]+=count
            totals[field]['pages:'+label]+=1
        result[field]=dict(categories)
    return result


def aggregate(workspace, journal, output, *, expected_revision, expected_policy):
    """Never reparse, read detail_projection, recalculate states or admit a page."""
    workspace, journal, output = map(lambda p: Path(p).resolve(), (workspace, journal, output))
    if output == journal.parent or output == workspace.parent:
        raise ValueError('aggregate_requires_separate_output_directory')
    with progress_operation(f'Attendance aggregate | revision={expected_revision} | read-only') as progress:
        progress.phase('Attendance aggregate | validate pinned journal and Workspace')
        with closing(ro(workspace)) as db, closing(ro(journal)) as index:
            db.execute('BEGIN')
            index.execute('BEGIN')
            identity = json.loads(index.execute("select value from meta where key='identity'").fetchone()[0])
            if identity['revision'] != expected_revision or identity['policy'] != expected_policy or revision(db) != expected_revision:
                raise ValueError('aggregate_snapshot_mismatch')
            source_meta = index.execute("select value from meta where key='source_scope_audit'").fetchone()
            if not source_meta or json.loads(source_meta[0])['identity'] != identity:
                raise ValueError('aggregate_source_scope_identity_missing_or_changed')
            prior = json.loads(journal.with_name('summary.json').read_bytes())
            groups = index.execute('select count(*) from groups').fetchone()[0]
            total = index.execute('select count(*) from pages').fetchone()[0]
            if (prior['identity'] != identity or prior['counts']['groups'] != groups or
                    prior['counts']['pages'] != total or prior['counts']['pending'] or prior['counts']['failed']):
                raise ValueError('aggregate_discovery_incomplete_or_changed')
            progress.phase('Attendance aggregate | reuse group diagnostics', total=groups)
            reasons, month_days = defaultdict(Counter), Counter()
            for record in index.execute('select id,payload from groups'):
                payload = unpack(record['payload'])
                if payload.get('publication') != 'PROPOSAL_ONLY' or payload.get('coverage_complete_claimed') is not False:
                    raise ValueError('aggregate_journal_contract_invalid')
                for hold in payload['expectations']['holds']:
                    reasons[(record['id'], hold['ref'])][hold['reason']] += 1
                for month in payload['expectations']['months']:
                    for day in month['days']:
                        month_days[day['status']] += 1
                    if any(day['status'] == 'VERIFY_MISSING_DAY' for day in month['days']):
                        for ref in month['refs']:
                            reasons[(record['id'], ref)]['monthly_missing_day_locator'] += 1
                progress.advance()
            # Attach read-only; one bounded join avoids individual detail/document reads.
            db.execute('attach database ? as discovery', (journal.as_uri()+'?mode=ro',))
            tables = {r[0] for r in db.execute("select name from sqlite_master where type='table'")}
            history_available = {'sources', 'detached_sources', 'canonical_review_history'} <= tables
            canonical_enabled = enabled(db)
            counts, blocks, fields, diagnostics = Counter(), defaultdict(Counter), defaultdict(Counter), Counter()
            breakdown = defaultdict(Counter)
            gap_totals = defaultdict(Counter)
            output.mkdir(parents=True, exist_ok=True)
            drilldown = output/'pages.jsonl'
            temporary = output/'pages.jsonl.tmp'
            lots = [r[0] for r in index.execute('select distinct lot from pages order by lot')]
            progress.phase('Attendance aggregate | projections and review protection', total=total)
            try:
                with temporary.open('w', encoding='utf-8') as stream:
                    for lot in lots:
                        history = source_history(db, lot) if history_available else {}
                        archive = archive_history(db, lot) if history_available else {}
                        for item in db.execute("select p.ref,p.group_id,s.sha,s.page,s.kind,s.status,s.reason,q.payload "
                                "from discovery.pages p left join discovery.source_scope s on s.lot=p.lot and s.ref=p.ref "
                                "left join explorer_projection q on q.lot=p.lot and q.ref=p.ref and q.stage='effective' where p.lot=? order by p.ref", (lot,)):
                            block = 'Blocco 1' if lot.startswith('Blocco 1/') else 'Blocco 2-input' if lot.startswith('Blocco 2-input/') else 'UNKNOWN'
                            row = json.loads(item['payload']) if item['payload'] else {}
                            notes = []
                            try:
                                state = stored_page_state(row, 'effective') if canonical_enabled else None
                            except ValueError:
                                state = None
                            canonical_valid = state is not None
                            if not canonical_valid:
                                notes.append('canonical_projection_unverified')
                            context = history_context(history, archive, row) if history_available and row else {}
                            protected = bool(context.get('history_protected') or context.get('history_scope') == 'reviewed' or row.get('review_history_present') or row.get('diagnostic_only'))
                            if not history_available:
                                notes.append('review_history_tables_unavailable')
                            eligible = row.get('operational_queue_eligible') if canonical_valid else None
                            if eligible and protected:
                                notes.append('canonical_history_conflict')
                            if not item['sha']:
                                notes.append('source_scope_missing')
                            locators = dict(reasons[(item['group_id'], item['ref'])])
                            diagnostics.update(locators)
                            item_counts = Counter(pages=1, protected=int(protected), canonical_valid=int(canonical_valid),
                                operational_flag_true=int(eligible is True), operational_flag_false=int(eligible is False),
                                operational_flag_unknown=int(eligible is None), incomplete=int(bool(notes)),
                                source_hold=int(item['status'] != 'ELIGIBLE_SOURCE_CENSUS'))
                            counts.update(item_counts)
                            blocks[block].update(item_counts)
                            for name,value in (('source_kind',item['kind']),('history_scope',context.get('history_scope')),
                                    ('stored_history_scope',row.get('history_scope')),('page_state_reason',row.get('page_state_reason')),
                                    ('page_state',state)):
                                breakdown[name][value or 'UNAVAILABLE'] += 1
                            gap_values = {}
                            for name in ('delivery_counts', 'gap_counts'):
                                value = row.get(name)
                                if isinstance(value, dict) and all(type(v) is int and v >= 0 for v in value.values()):
                                    fields[name]['available_pages'] += 1
                                    for key, value_count in value.items():
                                        fields[name]['items:'+key] += value_count
                                    gap_values[name] = value
                                else:
                                    fields[name]['unavailable_pages'] += 1
                            safe = dict(page_id=fingerprint([lot,item['ref']]), source_sha256=item['sha'], page=item['page'],
                                block=block, group_id=item['group_id'], source_kind=item['kind'], source_status=item['status'],
                                source_reason=item['reason'], page_state=state, protected=protected,
                                history_scope=context.get('history_scope'), stored_history_scope=row.get('history_scope'),
                                operational_queue_eligible=eligible, reasons=notes, diagnostics=locators,
                                gap_categories=gap_categories(row,gap_totals), **gap_values)
                            stream.write(json.dumps(safe, ensure_ascii=False)+'\n')
                            progress.advance()
                temporary.replace(drilldown)
            finally:
                temporary.unlink(missing_ok=True)
            report = dict(identity=identity, status='PARTIAL' if counts['incomplete'] else 'COMPLETE',
                publication='PROPOSAL_ONLY', coverage_complete_claimed=False, counts=dict(counts), groups=groups,
                blocks={k:dict(v) for k,v in blocks.items()}, field_availability={k:dict(v) for k,v in fields.items()},
                breakdown={k:dict(v) for k,v in breakdown.items()},
                gap_types={k:dict(v) for k,v in gap_totals.items()},
                diagnostic_occurrences=dict(diagnostics), month_day_occurrences=dict(month_days),
                candidates=[], candidate_status='NONE_CANONICALLY_ELIGIBLE' if not counts['operational_flag_true'] else 'EXCLUSION_LEDGER_REQUIRED',
                notes=['Monthly missing days are group locators, not verified missing rows.',
                       'Residual reasons and gap evidence type:status are separate; occurrences are not page counts or newly missing events.',
                       'Operational eligibility is the validated stored flag; no inferred admission.',
                       'No candidate selected without independent source-exclusion validation.'],
                drilldown_path=str(drilldown))
            report_path = output/'summary.json'
            progress.phase('Attendance aggregate | publish local report', total=1)
            write_json(str(report_path),report)
            progress.advance()
            progress.finish(status='partial' if counts['incomplete'] else 'success',
                details=f"pages={total} reused={total} new_processing=0 failed={counts['incomplete']} pending=0 report={report_path}")
            return report, report_path
