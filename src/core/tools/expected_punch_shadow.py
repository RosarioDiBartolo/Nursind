"""Bounded read-only geometry-first diagnostic, outside parser fingerprint."""
from collections import Counter
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import time
import zlib

from core.integration.revision_values import event_attributes
from core.pipeline.fingerprints import file_digest,fingerprint
from core.semantic.models import event_pairing_status
from core.tools.expected_punch_effective_filter import Coverage
from core.tools.expected_punch_region import detect
from core.tools.expected_punch_visual_receipts import VisualReceipts
from core.tools import expected_punch_effective_filter,expected_punch_region,expected_punch_visual_receipts


SCHEMA='nursind.expected_punch.shadow.v1'
MAX_PAGES=2000


def _need(ok,reason):
    if not ok:raise ValueError(reason)


def _literal(entity):
    a=event_attributes(entity);return (a['date'],a['time'],a['direction'])


def _hint_upper_bound(candidates,missing):
    """Maximum one-to-one lexical match of candidate hints to missing value multiset.

    Not a physical match or measured detector recall; no inferred direction.
    """
    slots=list(missing.elements());edges=[]
    for c in candidates:
        h=set(c.get('possible_clock_cores') or [])
        edges.append([i for i,(d,t,k) in enumerate(slots) if d==c.get('date') and t in h and k==c.get('possible_direction')])
    owners={}
    def assign(n,seen):
        for slot in edges[n]:
            if slot in seen:continue
            seen.add(slot)
            if slot not in owners or assign(owners[slot],seen):
                owners[slot]=n;return True
        return False
    return sum(assign(n,set()) for n in range(len(edges)))


def evaluate(gold,page,candidates):
    if not gold.get('complete'):
        return dict(status='HOLD_INCOMPLETE_GOLD',known_literal_count=len(gold.get('events',[])))
    actual=Counter((x['date'],x['time'],x['direction']) for x in gold['events'])
    predicted=Counter(_literal(e) for e in page['entities'] if e['type']=='event' and event_pairing_status(e)=='READY')
    missing=actual-predicted
    return dict(status='LITERAL_ONLY_GOLD' if any(x.get('bbox') is None for x in gold['events']) else 'LITERAL_ONLY_EVALUATION',
        classification=gold['classification'],gold_literals=sum(actual.values()),effective_literals=sum(predicted.values()),
        missing_literals=sum(missing.values()),extra_literals=sum((predicted-actual).values()),
        has_missing_literals=bool(missing),has_candidate=bool(candidates),
        hint_upper_bound=_hint_upper_bound(candidates,missing),
        physical_precision=None,physical_recall=None)


def assess_page(page,source_digest,layout_revision):
    layout=page.get('integration_context',{}).get('spatial_context') or {}
    coverage=Coverage(layout,page,source_digest,layout_revision)
    if not coverage.bound:return dict(status='HOLD_LAYOUT_IDENTITY',candidates=[])
    evidence=page.get('diagnostics') or {}
    if evidence.get('layout_revision')!=layout_revision or evidence.get('source_digest')!=source_digest:
        return dict(status='HOLD_PARSER_EVIDENCE_IDENTITY',candidates=[])
    occupied=[(a['line_id'],a['bbox']) for a in evidence.get('parser_trace',[]) if a.get('line_id') and a.get('bbox')]
    try:
        expected=detect(layout,evidence,occupied_regions=occupied)
        records=[dict(candidate=c,disposition=coverage.classify(c)) for c in expected]
    except (ValueError,TypeError,KeyError,IndexError,ZeroDivisionError) as exc:
        return dict(status='HOLD_MALFORMED_EVIDENCE',error=type(exc).__name__,candidates=[])
    return dict(status='SHADOW',effective_page_sha256=fingerprint(page),candidates=records)


def load_selection(path,gold_path=None,gold_sha=None):
    raw=json.loads(path.read_bytes());rows=raw.get('records',raw.get('pages',[]))
    _need(isinstance(rows,list) and rows,'selection_missing')
    gold={}
    if gold_path:
        _need(gold_sha and file_digest(gold_path)==gold_sha,'gold_checksum_mismatch')
        ledger=json.loads(gold_path.read_bytes())
        _need(raw.get('id')==ledger.get('manifest_id'),'gold_manifest_mismatch')
        gold={x['sample_id']:x for x in ledger['records']}
        _need(len(gold)==len(ledger['records']),'gold_duplicate_identity')
        rows=[x for x in rows if x.get('split')=='confirmatory' and x.get('sample_id') in gold]
        _need(len(rows)==len(gold),'gold_selection_incomplete')
        for row in rows:
            g=gold[row['sample_id']]
            _need(g['source_digest']==row['source_digest'] and str(g['page_no'])==str(row['page_no']),'gold_source_identity_mismatch')
    _need(0<len(rows)<=MAX_PAGES and len({(x['lot'],x['ref']) for x in rows})==len(rows),'selection_limit_or_duplicate')
    return rows,gold


def run(workspace,selection,output,*,revision,gold_path=None,gold_sha=None,visual_ledger=None,visual_ledger_sha=None):
    """No mutation of Workspace, Extract, Parsed, source PDF or operational gaps."""
    _need(not output.exists() and output.resolve()!=workspace.resolve(),'fresh_diagnostic_output_required')
    selection_sha=file_digest(selection)
    rows,gold=load_selection(selection,gold_path,gold_sha)
    _need(bool(visual_ledger)==bool(visual_ledger_sha),'visual_ledger_and_sha_required')
    visual=VisualReceipts(visual_ledger,visual_ledger_sha,workspace.resolve().parent) if visual_ledger else None
    records=[];start=time.monotonic()
    with closing(sqlite3.connect(workspace.resolve().as_uri()+'?mode=ro',uri=True)) as db:
        db.execute('BEGIN')
        current=int(db.execute("SELECT value FROM metadata WHERE key='revision'").fetchone()[0]);_need(current==revision,'workspace_revision_changed')
        for row in rows:
            lot,ref=row['lot'],row['ref']
            payload=db.execute('SELECT payload FROM detail_projection WHERE lot=? AND ref=?',(lot,ref)).fetchone()
            rec=dict(lot=lot,ref=ref,sample_id=row.get('sample_id'),status='HOLD_MISSING_PAGE',candidates=[])
            if payload:
                page=json.loads(zlib.decompress(payload[0]))['page'];source=page.get('integration_context',{}).get('page',{}).get('source_digest');layout=page.get('geometry',{}).get('layout_revision')
                if (row.get('source_digest') and row['source_digest']!=source) or page['page_ref']!=ref:
                    rec['status']='HOLD_SOURCE_CHANGED'
                elif row.get('layout_revision') and row['layout_revision']!=layout and not gold:
                    rec['status']='HOLD_LAYOUT_CHANGED'
                else:
                    rec.update(source_digest=source,layout_revision=layout,historical_layout_changed=bool(row.get('layout_revision') and row['layout_revision']!=layout))
                    rec.update(assess_page(page,source,layout))
                    if visual and rec['candidates']:
                        db.row_factory=sqlite3.Row
                        sources=[dict(x) for x in db.execute('SELECT rowid,* FROM sources WHERE lot=? AND ref=? ORDER BY rowid',(lot,ref))]
                        detached={x[0] for x in db.execute('SELECT id FROM detached_sources WHERE lot=?',(lot,))}
                        for item in rec['candidates']:
                            if item['disposition']['covered']:continue
                            disposition=visual.classify(lot,ref,page['integration_context']['spatial_context'],page,item['candidate'],sources,detached)
                            if disposition:
                                item['before_visual_receipt']=item['disposition'];item['disposition']=disposition
                        db.row_factory=None
                    if row.get('sample_id') in gold:
                        rec['gold']=evaluate(gold[row['sample_id']],page,[x['candidate'] for x in rec['candidates']])
            records.append(rec)
        _need(int(db.execute("SELECT value FROM metadata WHERE key='revision'").fetchone()[0])==revision,'shadow_snapshot_changed')
    # Confirm the read snapshot was current at completion; no silent stale report.
    with closing(sqlite3.connect(workspace.resolve().as_uri()+'?mode=ro',uri=True)) as db:
        _need(int(db.execute("SELECT value FROM metadata WHERE key='revision'").fetchone()[0])==revision,'workspace_changed_during_shadow')
    _need(file_digest(selection)==selection_sha and (gold_path is None or file_digest(gold_path)==gold_sha),'shadow_selection_changed')
    _need(visual is None or file_digest(visual.path)==visual.sha,'visual_ledger_changed_during_shadow')
    dispositions=Counter(x['disposition']['disposition'] for r in records for x in r['candidates'])
    metrics=Counter();complete_gold=[r['gold'] for r in records if r.get('gold',{}).get('status','').startswith('LITERAL_ONLY') and r['status']=='SHADOW']
    for g in complete_gold:
        metrics['complete_pages']+=1;metrics['gold_literals']+=g['gold_literals'];metrics['effective_literals']+=g['effective_literals'];metrics['missing_literals']+=g['missing_literals'];metrics['extra_literals']+=g['extra_literals']
        metrics['pages_with_missing_literals']+=int(g['has_missing_literals']);metrics['missing_pages_with_candidate']+=int(g['has_missing_literals'] and g['has_candidate']);metrics['no_missing_pages_with_candidate']+=int(not g['has_missing_literals'] and g['has_candidate'])
        metrics['nonattendance_pages_with_candidate']+=int(g['classification']=='NON_ATTENDANCE' and g['has_candidate'])
        metrics['lexical_hint_upper_bound']+=g['hint_upper_bound']
    report=dict(schema=SCHEMA,publication='shadow',workspace_revision=revision,selection_sha256=selection_sha,gold_sha256=gold_sha,visual_ledger_sha256=visual_ledger_sha,producer=fingerprint([file_digest(Path(__file__)),file_digest(Path(expected_punch_effective_filter.__file__)),file_digest(Path(expected_punch_region.__file__)),file_digest(Path(expected_punch_visual_receipts.__file__))]),counts=dict(Counter(r['status'] for r in records)),candidate_dispositions=dict(dispositions),gold_holds=dict(Counter(r['gold']['status'] if r['status']=='SHADOW' else r['status'] for r in records if r.get('gold') and (r['status']!='SHADOW' or r['gold']['status']=='HOLD_INCOMPLETE_GOLD'))),literal_only_metrics=dict(metrics),physical_precision=None,physical_recall=None,records=records,seconds=round(time.monotonic()-start,3))
    report['checksum']=fingerprint(report)
    output.parent.mkdir(parents=True,exist_ok=True)
    with output.open('x',encoding='utf-8') as f:json.dump(report,f,ensure_ascii=False,indent=2)
    return report
