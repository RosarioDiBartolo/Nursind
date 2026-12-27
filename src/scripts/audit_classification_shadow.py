"""Shadow detector for attendance evidence on summary/non-attendance pages.

Uses cached layout only, with existing independent parser evidence and explicit
clock anchors; never reconstructs dates, creates events or changes classification.
"""
import argparse
from bisect import bisect_left
from calendar import monthrange
from collections import Counter
import hashlib
import json
import logging
from pathlib import Path
import re
import sqlite3
import time

from _bootstrap import bootstrap
bootstrap()
from core.drive.logging_utils import setup_logging
from core.events.extraction.page_analysis import classify_page_kind
from core.events.extraction.page_evidence import analyze_page
from core.events.extraction.parsers.common import iter_preferred_lines
from core.events.extraction.parsers.explicit_punches import explicit_signals
from core.events.extraction.parsers.structural_rows import summary_line
from core.parsing import infer_year_month_from_text, normalize_text
from core.pipeline.fingerprints import fingerprint
from core.pipeline_audit.dataset import load_datasets
from core.workspace.global_parser_replay import unpack

LOG = logging.getLogger(__name__)
SCHEMA = 'nursind.pipeline_audit.attendance_classification_shadow.v1'
TARGET_KINDS = {'summary', 'cover', 'metadata', 'unknown'}
TARGET_STATES = {'NON_ATTENDANCE', 'EXCLUDED', 'EMPTY_VALID'}
MONTHLY_HEADER = re.compile(r'\brilevazione\s+del\s+mese\s+di\b', re.I)
JUSTIFICATION_HEADER = re.compile(r'^giustificativ', re.I)
DAY_CELL = re.compile(r'0?[1-9]|[12][0-9]|3[01]')


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def monotone_length(values):
    """Count corroborating printed numeric cells; never fill a missing day."""
    tail = []
    for value in values:
        idx = bisect_left(tail, value)
        if idx == len(tail):
            tail.append(value)
        else:
            tail[idx] = value
    return len(tail)


def calendar_lane(layout, text, page_record):
    """Conservative monthly, left-day, right-justification table-family signature."""
    empty = dict(status='NOT_PROVED', calendar_cells=[], clock_anchors=[],
                 corroborating_numeric_cells=0, cooccurring_rows=0)
    width = layout.get('width')
    height = layout.get('height')
    if not isinstance(width, (int, float)) or not isinstance(height, (int, float)) or min(width,height)<=0:
        return empty
    # Positive monthly title, not a document filename or nearby print date.
    leading = '\n'.join(text.splitlines()[:8])
    if not MONTHLY_HEADER.search(normalize_text(leading)):
        return empty | {'reason':'MONTHLY_TITLE_NOT_FOUND'}
    year, month = infer_year_month_from_text(leading)
    # Workspace imports parser CSV values as decimal strings; the period
    # primitive returns integers. Compare strictly normalized numeric values.
    raw_period = (page_record.get('page_year'), page_record.get('page_month'))
    if not all(re.fullmatch(r'[0-9]+', str(v or '')) for v in raw_period):
        return empty | {'reason':'MISSING_OR_INVALID_PARSED_PERIOD'}
    if not year or not month or (year, month) != tuple(map(int,raw_period)):
        return empty | {'reason':'PRINTED_PERIOD_MISMATCH'}
    last_day = monthrange(year, month)[1]
    views = iter_preferred_lines({'layout': {'pages': [layout]}, 'document': {'full_text': text}})
    header = None
    for i, line in enumerate(views[:12]):
        for word in line.words:
            if JUSTIFICATION_HEADER.match(normalize_text(str(word.get('text','')))):
                x0 = float(word['x0']) / width
                if .25 < x0 < .8:
                    header = (i, x0)
                    break
        if header is not None:
            break
    if header is None:
        return empty | {'reason':'JUSTIFICATION_BOUNDARY_NOT_FOUND'}
    header_idx, right = header
    cells, clocks, joint = [], [], set()
    for i, line in enumerate(views[header_idx+1:], start=header_idx+1):
        if summary_line(line.text):
            break
        day_cells = []
        for word in line.words:
            token = str(word.get('text','')).strip()
            if DAY_CELL.fullmatch(token) and int(token) <= last_day:
                x0, x1 = float(word['x0'])/width, float(word['x1'])/width
                if 0 <= x0 < x1 <= .06:
                    day_cells.append({'printed_numeric_cell':token,'line_no':line.line_no,
                                      'bbox':[word['x0'],word['y0'],word['x1'],word['y1']]})
        cells.extend(day_cells)
        # Day=1 is an unused argument required by the existing lexical recognizer.
        # Neither the fabricated day nor any derived event date leaves this function.
        for event in explicit_signals(line, 1, ''):
            if event.event_kind not in ('E','U'):
                continue
            box = [event.source_bbox_x0,event.source_bbox_y0,event.source_bbox_x1,event.source_bbox_y1]
            if any(x is None for x in box):
                continue
            x0,y0,x1,y1=map(float,box)
            if not (.035 * width <= x0<x1<=right*width and 0<=y0<y1<=height):
                continue
            clocks.append({'direction':event.event_kind,'time_token':event.event_time_hhmm,
                           'line_no':line.line_no,'bbox':box,
                           'word_start':event.source_word_start,'word_end':event.source_word_end})
            if len(day_cells)==1 and day_cells[0]['bbox'][2] <= x0:
                joint.add(i)
    length = monotone_length(int(r['printed_numeric_cell']) for r in cells)
    directions = {r['direction'] for r in clocks}
    positive = length >= 5 and len(joint)>=3 and len(clocks)>=6 and directions=={'E','U'}
    return dict(status='STRONG_LAYOUT_SYMPTOM' if positive else 'INSUFFICIENT',
                printed_period=f'{year:04d}-{month:02d}', justification_boundary_x=right*width,
                calendar_cells=cells, clock_anchors=clocks, corroborating_numeric_cells=length,
                cooccurring_rows=len(joint))


def detect(page):
    pr, quality = page['page_record'], page.get('quality', {})
    layout = (page.get('integration_context') or {}).get('spatial_context') or {}
    target = pr.get('page_kind') in TARGET_KINDS or any(
        quality.get(k) in TARGET_STATES for k in ('effective_state','functional_state','documentary_state'))
    if not target:
        return {'status':'NOT_TARGET'}
    if not layout.get('lines') or not layout.get('words'):
        return {'status':'HOLD_LAYOUT'}
    text = '\n'.join(str(line.get('text') or '') for line in layout['lines'])
    evidence = analyze_page(layout, text)
    classification = evidence.get('classification_evidence',{})
    signal = dict(relevance=evidence['relevance'], independent_rows=len(evidence.get('rows',[])),
                  independent_punches=len(evidence.get('punches',[])),
                  administrative_family=classification.get('non_attendance_family'),
                  administrative_terms=bool(evidence.get('signals',{}).get('administrative_terms')))
    lane = calendar_lane(layout, text, pr)
    eligible = (signal['relevance']=='attendance' and not signal['administrative_family']
                and not signal['administrative_terms'] and signal['independent_rows']>0
                and signal['independent_punches']>0)
    if eligible and lane['status']=='STRONG_LAYOUT_SYMPTOM':
        state='POTENTIAL_WRONG_CLASSIFICATION'
    elif eligible:
        state='ATTENDANCE_CONTRADICTION_ONLY'
    else:
        state='NO_POSITIVE_SIGNATURE'
    return dict(status=state, signal=signal, monthly_lane=lane,
                existing_classify_page_kind=classify_page_kind(
                    page_text=text,rows_considered=int(pr.get('rows_considered') or 0)),
                summary_markers=[marker for marker in ('totali','riepilogo','saldo','indennita')
                                 if marker in normalize_text(text)],
                raw_rows_considered=pr.get('rows_considered'),
                existing_page_kind=pr.get('page_kind'),
                existing_decision=pr.get('decision'),
                existing_quality_state=pr.get('quality_state'),
                existing_functional_state=quality.get('functional_state'),
                existing_effective_state=quality.get('effective_state'),
                admission='NONE', next_action='LOCAL_SOFTWARE_OR_EXISTING_EVIDENCE_ONLY')


def read_page(conn, revision, sel):
    lot,ref=sel['lot'],sel['ref']
    row=conn.execute('select p.number,d.payload from pages p join detail_projection d using(lot,ref)'
                     ' where p.lot=? and p.ref=?',(lot,ref)).fetchone()
    require(row is not None and row[0]==sel['page_no'],'page assignment mismatch')
    blob=row[1]; sha=hashlib.sha256(blob).hexdigest(); p=unpack(blob)['page']
    require(p['page_record'].get('source_digest')==sel['source_digest'] and
            p['geometry'].get('layout_revision')==sel['layout_revision'],'source/layout identity mismatch')
    require(conn.execute("select value from metadata where key='revision'").fetchone()==(revision,),
            'Workspace revision changed')
    if sel.get('detail_blob_sha256'):
        require(sha==sel['detail_blob_sha256'],'physical proof ledger detail mismatch')
    sources=conn.execute('select kind,origin,active from sources where lot=? and ref=?',(lot,ref)).fetchall()
    return p,sha,[{'kind':a,'origin':b,'active':c} for a,b,c in sources]


def run(workspace, ledger_path, dataset_triples, revision):
    ledger_raw=ledger_path.read_bytes()
    ledger=json.loads(ledger_raw)
    require(str(ledger['workspace_revision'])==str(revision) and ledger['publication']=='none',
            'wrong proof ledger revision/publication')
    cases=[p for p in ledger['pages'] if p['case'] in {'22','23','24','25'}]
    require({p['case'] for p in cases}=={'22','23','24','25'} and len(cases)==4 and
            all(p['visual_classification']=='attendance' for p in cases),'proof cohort mismatch')
    datasets, records, _=load_datasets(dataset_triples, revision)
    controls=[r for r in records.values() if r['gold'] and
              r['gold']['label_status']=='nonattendance_confirmed']
    require(controls,'no sealed historical nonattendance controls')
    cohort=[(dict(p,ref=p['page_ref']), 'PROOF_ATTENDANCE_SUSPECT',p['case']) for p in cases]
    cohort.extend((r['selection'],'ADJUDICATED_NONATTENDANCE_CONTROL',r['selection']['sample_id'])
                  for r in controls)
    require(len({(p['lot'],p['ref']) for p,_,_ in cohort})==len(cohort) and
            len({(p['source_digest'],p['page_no']) for p,_,_ in cohort})==len(cohort),
            'cohort assignment/source overlap')
    LOG.info('Classification shadow: %d proof pages and %d development controls',len(cases),len(controls))
    start=time.monotonic(); results=[]; counts=Counter()
    conn=sqlite3.connect(workspace.resolve().as_uri()+'?mode=ro',uri=True)
    conn.execute('pragma query_only=ON')
    try:
        require(conn.execute("select value from metadata where key='revision'").fetchone()==(revision,),
                'workspace revision mismatch')
        for idx,(sel,role,sid) in enumerate(cohort,1):
            p,detail_sha,sources=read_page(conn,revision,sel)
            result=detect(p)
            identity={k:sel[k] for k in ('lot','ref','source_digest','page_no','layout_revision')}
            results.append(dict(identity=identity,sample_id=sid,cohort=role,detail_sha=detail_sha,
                                historical_sources=sources,review_campaign_eligible=False,
                                **result))
            counts[role,result['status']]+=1
            if idx%10==0 or idx==len(cohort):
                elapsed=time.monotonic()-start
                LOG.info('Classification shadow %d/%d (%.1f%%) elapsed %.1fs, ETA %.1fs',
                         idx,len(cohort),100*idx/len(cohort),elapsed,elapsed/idx*(len(cohort)-idx))
    finally:
        conn.close()
    report=dict(schema=SCHEMA,revision=revision,publication='none',
                exposure='DEVELOPMENT_EXPOSED',population_prevalence_allowed=False,
                proof_ledger_sha256=hashlib.sha256(ledger_raw).hexdigest(),
                dataset_ids=[d['manifest_id'] for d in datasets],pages=results,
                counts={role:{status:n for (r,status),n in counts.items() if r==role}
                        for role in sorted({r for r,_ in counts})},
                limitation='Cached layout coordinates not newly mapped to PDF; calendar cells and '
                           'explicit clocks are symptoms, not admitted row dates or timbrature. '
                           'Controls are historical exposed gold, not a new independent holdout. '
                           'No queued AI/manual rereview.')
    report['id']=fingerprint(report)
    return report


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--workspace',type=Path,default=Path('runs/.workspace.sqlite'))
    parser.add_argument('--ledger',type=Path,required=True)
    parser.add_argument('--dataset',nargs=3,action='append',type=Path,required=True)
    parser.add_argument('--revision',type=int,required=True)
    parser.add_argument('--out',type=Path,required=True)
    parser.add_argument('--verbose',action='store_true')
    parser.add_argument('--json',action='store_true')
    args=parser.parse_args();setup_logging(verbose=args.verbose)
    LOG.info('Classification shadow start rev=%d: sealed cohort inputs',args.revision)
    start=time.monotonic()
    report=run(args.workspace,args.ledger,args.dataset,args.revision)
    raw=json.dumps(report,ensure_ascii=False,indent=2).encode()
    args.out.parent.mkdir(parents=True,exist_ok=True)
    if args.out.exists():
        require(args.out.read_bytes()==raw,'existing report differs; choose new destination')
    else:
        with args.out.open('xb') as f:f.write(raw)
    LOG.info('Classification shadow COMPLETE %d pages in %.1fs | %s',len(report['pages']),
             time.monotonic()-start,args.out)
    print(raw.decode() if args.json else f"Classification shadow {len(report['pages'])} pages | "
          f"{report['counts']} | {args.out}")
    return 0


if __name__=='__main__':
    raise SystemExit(main())
