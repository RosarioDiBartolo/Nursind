"""Independent coverage acceptance; read-only samples and shadow scoring.

Document clusters are the sampling units, not individual iid pages. No result
here changes Workspace delivery state or constitutes an admission decision.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from contextlib import closing
import json
from pathlib import Path
import sqlite3

from core.pipeline.fingerprints import file_digest, fingerprint
from core.punch_coverage.benchmarks.holdout import (
    digest, document_key, source_alias, exclusion_inventory, freeze_predictions,
)
from core.punch_coverage.benchmarks.metrics import score_case, event_key

SCHEMA = 'nursind.coverage_acceptance.v1'
SEED = '20261227-astra-acceptance-locked-v1'
ALLOWED = {'SUPPORTED', 'SUSPECT', 'INDETERMINATE', 'NOT_RUN'}


def sealed(data):
    return dict(data, id=fingerprint(data))


def validate_seal(data):
    if data.get('id') != fingerprint({k: v for k, v in data.items() if k != 'id'}):
        raise ValueError('seal_mismatch')


def save(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    # Never overwrite a registered experiment or result.
    with path.open('x', encoding='utf-8') as f:
        json.dump(data, f, ensure_ascii=False, indent=2)


def zero_error_bound(n, alpha=.05):
    """One-sided Clopper-Pearson upper bound for independent zero errors."""
    return 1-alpha**(1/n) if n > 0 else None


def rank(seed, *parts):
    return fingerprint([seed, *parts])


def choose(rows, seed, ready_n, challenge_n):
    """Uniform deterministic source-cluster rank; one random page per source.

    Challenge prioritizes underrepresented state and lot, never detector output.
    READY random arm and challenge share no source or alias.
    """
    clusters = defaultdict(list)
    for r in rows:
        clusters[r['source_digest']].append(r)
    selected, aliases, docs, sources = [], set(), set(), set()

    def available(r):
        return (r['source_digest'] not in sources and r['doc_key'] not in docs
                and source_alias(r['ref']) not in aliases)

    def add(r, arm):
        sources.add(r['source_digest']); docs.add(r['doc_key'])
        if source_alias(r['ref']): aliases.add(source_alias(r['ref']))
        selected.append(dict(r, arm=arm))

    for sha in sorted(clusters, key=lambda x: rank(seed, 'ready-source', x)):
        pool = [r for r in clusters[sha] if r['state']=='READY' and available(r)]
        if pool:
            add(min(pool, key=lambda r:rank(seed,'ready-page',r['lot'],r['ref'])), 'random_ready')
        if len(selected)>=ready_n:break
    challenge = [r for r in rows if available(r)]
    # Keep one representative per source/state/lot and use a stable rank.
    representatives = {}
    for r in challenge:
        key = (r['source_digest'],r['state'],r['lot'])
        priority = rank(seed,'challenge-page',r['lot'],r['ref'])
        if key not in representatives or priority < representatives[key][0]: representatives[key]=(priority,r)
    groups = defaultdict(list)
    for priority,r in representatives.values():groups[(r['state'],r['lot'])].append((priority,r))
    for pool in groups.values():pool.sort(key=lambda t:t[0], reverse=True)
    counts = Counter(); lots = Counter()
    for _ in range(challenge_n):
        for key,pool in list(groups.items()):
            while pool and not available(pool[-1][1]): pool.pop()
            if not pool: del groups[key]
        if not groups:break
        key=min(groups, key=lambda k:(counts[k[0]],lots[k[1]],rank(seed,'group',*k)))
        _,r=groups[key].pop(); add(r,'stratified_challenge');counts[key[0]]+=1;lots[key[1]]+=1
    return selected


def freeze(workspace, revision, exclusions, ready_n=299, challenge_n=100, seed=SEED):
    excluded_docs, excluded_shas, excluded_aliases, receipts=exclusion_inventory(exclusions)
    population=Counter(); skipped=Counter(); rows=[]
    uri=workspace.resolve().as_uri()+'?mode=ro'
    with closing(sqlite3.connect(uri,uri=True)) as db:
        db.execute('PRAGMA query_only=ON');db.execute('BEGIN')
        if db.execute("SELECT value FROM metadata WHERE key='revision'").fetchone()!=(revision,):raise ValueError('revision_mismatch')
        for lot,ref,raw in db.execute("SELECT lot,ref,payload FROM explorer_projection WHERE stage='effective' ORDER BY lot,ref"):
            r=json.loads(raw);state=r.get('state');sha=r.get('source_sha256');doc=document_key(ref)
            population[(lot,state or 'UNKNOWN')]+=1
            if not digest(sha):skipped['missing_source']+=1;continue
            if sha in excluded_shas or doc in excluded_docs or source_alias(ref) in excluded_aliases:skipped['exposed']+=1;continue
            rows.append(dict(lot=lot,ref=ref,source_digest=sha,doc_key=doc,state=state or 'UNKNOWN',page_kind=r.get('page_kind')))
        selection=choose(rows,seed,ready_n,challenge_n); records=[]; predictions=[]
        for i,r in enumerate(selection):
            row=db.execute('SELECT number,payload FROM pages WHERE lot=? AND ref=?',(r['lot'],r['ref'])).fetchone()
            p=json.loads(row[1]) if row else {}; geo=p.get('geometry') or {};ctx=(p.get('integration_context') or {}).get('page') or {}
            q=dict(r,sample_id=f'astra-{i:04}',page_no=row[0] if row else None,layout_revision=geo.get('layout_revision'),rotation_ccw=geo.get('rotation_ccw'),layout_family=f"{r['page_kind']}:{'landscape' if (geo.get('width') or 0)>(geo.get('height') or 0) else 'portrait'}:{geo.get('rotation_ccw')}",parser=ctx.get('parser_run'),parsed_payload_digest=fingerprint(p) if row else None)
            records.append(q)
            if not row or ctx.get('source_digest')!=r['source_digest'] or not digest(q['layout_revision']) or not q['parser']:
                predictions.append(dict(sample_id=q['sample_id'],status='HOLD_IDENTITY'));continue
            try:predictions.append(dict(freeze_predictions(db,q),status='FROZEN'))
            except (ValueError,KeyError,AssertionError,TypeError):predictions.append(dict(sample_id=q['sample_id'],status='HOLD_PROJECTION'))
    manifest=sealed(dict(schema=SCHEMA,revision=revision,seed=seed,records=records,exclusions=receipts,population=[dict(lot=l,state=s,pages=n) for (l,s),n in sorted(population.items())],skipped=dict(skipped),quota=dict(random_ready=ready_n,stratified_challenge=challenge_n),estimand='random eligible READY source cluster then random READY page; not uniform page prevalence',independence='unique PDF SHA/doc/source alias, family correlation not eliminated; recorded exposures only'))
    blind=[{k:r[k] for k in ('sample_id','source_digest','page_no','rotation_ccw')} for r in records]
    return manifest,sealed(dict(schema=SCHEMA,manifest_id=manifest['id'],revision=revision,records=predictions)),dict(schema=SCHEMA,manifest_id=manifest['id'],records=blind)


def intersection(a,b):
    return max(0,min(a[2],b[2])-max(a[0],b[0]))*max(0,min(a[3],b[3])-max(a[1],b[1]))


def iou(a,b):
    inter=intersection(a,b);return inter/((a[2]-a[0])*(a[3]-a[1])+(b[2]-b[0])*(b[3]-b[1])-inter) if inter else 0


def box_ok(b):
    return isinstance(b,(tuple,list)) and len(b)==4 and all(isinstance(v,(int,float)) and 0<=v<=1 for v in b) and b[0]<b[2] and b[1]<b[3]


def matched_boxes(gold,candidates,threshold=.5):
    """Max-cardinality physical IoU match with no reuse across occurrences."""
    if any(not box_ok(b) for b in [*gold,*candidates]):raise ValueError('invalid_box')
    edges=[[i for i,b in enumerate(candidates) if iou(a,b)>=threshold] for a in gold];owners={}
    def visit(j,seen):
        for i in edges[j]:
            if i in seen:continue
            seen.add(i)
            if i not in owners or visit(owners[i],seen):owners[i]=j;return True
        return False
    return sum(visit(j,set()) for j in range(len(gold)))


def summarize(rows):
    c=Counter()
    for r in rows:
        c['pages']+=1
        defect=r.get('defect'); signal=r.get('signal','NOT_RUN'); ready=r.get('declared_complete',r.get('ready',False))
        c['known_defective']+=defect is True;c['known_exact']+=defect is False;c['unknown']+=defect is None
        c['suspect']+=signal=='SUSPECT';c['indeterminate']+=signal in ('INDETERMINATE','NOT_RUN')
        c['defects_detected']+=defect is True and signal=='SUSPECT';c['defects_abstained']+=defect is True and signal in ('INDETERMINATE','NOT_RUN')
        c['exact_suspect']+=defect is False and signal=='SUSPECT';c['ready']+=bool(ready);c['false_ready']+=bool(ready) and defect is True;c['unknown_ready']+=bool(ready) and defect is None
        c['omission_pages']+=r.get('missing',0)>0;c['omission_pages_detected']+=r.get('missing',0)>0 and signal=='SUSPECT'
        c['missing_events']+=r.get('missing',0);c['extra_events']+=r.get('extra',0)
        for k in ('localized','physical_gold','proposed','correct_proposed','lost_events'):c[k]+=r.get(k,0)
    def rate(a,b):return c[a]/c[b] if c[b] else None
    return dict(counts=dict(c), detection_recall=rate('defects_detected','known_defective'),omission_page_recall=rate('omission_pages_detected','omission_pages'),false_alarm_rate=rate('exact_suspect','known_exact'),false_ready_rate_known= c['false_ready']/(c['ready']-c['unknown_ready']) if c['ready']>c['unknown_ready'] else None,coverage_decision_rate=rate('ready','pages'),physical_recall=rate('localized','physical_gold'),recovery_precision=rate('correct_proposed','proposed'))


def historical(evidence, omissions, comparison):
    raw=json.loads(evidence.read_bytes());rows=[]
    for r in raw['pages']:
        rows.append(dict(defect={'exact':False,'defect':True,'unknown':None}[r['state']],signal=r['signal'],ready=r['ready'],missing=r['missing'],extra=r['extra'],anchor=r['observed_anchor_ratio']))
    ready=[r for r in rows if r['ready']];comp=json.loads(comparison.read_bytes());gold=json.loads(omissions.read_bytes())
    if comp['gold_sha256']!=file_digest(omissions):raise ValueError('physical_gold_mismatch')
    if len(comp['records'])!=len(gold['records']):raise ValueError('physical_scope_mismatch')
    return sealed(dict(schema=SCHEMA,mode='HISTORICAL_DEVELOPMENT_ONLY',revision=raw['revision'],evidence_sha256=file_digest(evidence),overall=summarize(rows),ready=summarize(ready),ready_non_suspect=summarize([r for r in ready if r['signal']!='SUSPECT']),ready_non_suspect_anchored=summarize([r for r in ready if r['signal']!='SUSPECT' and r['anchor']==1]),physical_development=dict(gold=len(gold['records']),strict=sum(r['strict_localized'] for r in comp['records']),candidate_covered=sum(r['candidate_covered'] for r in comp['records']),gold_sha256=file_digest(omissions),comparison_sha256=file_digest(comparison)),acceptance='INCONCLUSIVE_HISTORICAL_NOT_INDEPENDENT'))


def coverage_decision(prediction):
    """A complete decision needs a nonempty, affirmatively exhaustive inventory.

    This is a contract, not evidence that the asserted inventory is exhaustive.
    Review/hold/no-token/unknown cannot be promoted by absence of gaps.
    """
    regions=prediction.get('regions') or []
    if prediction.get('signal')=='SUSPECT' or any(r.get('status')=='SUSPECT' for r in regions):return 'SUSPECT'
    if (prediction.get('inventory_exhaustive') is True and regions and
        len({r.get('region_id') for r in regions})==len(regions) and
        all(r.get('region_id') and r.get('evidence_id') and r.get('status') in ('REPRESENTED','VERIFIED_EMPTY','VERIFIED_NON_PUNCH') for r in regions)):
        return 'SUPPORTED'
    return 'INDETERMINATE'


def evaluate(manifest, baseline, predictions, gold):
    """Compare a sealed, pre-label prediction to independently annotated truth.

    Gold missing a label remains unknown; predictions missing a row remain NOT_RUN.
    Source page/layout exact match is mandatory. Physical gold is only the
    separately adjudicated omitted occurrences, not candidate-generated labels.
    """
    for packet in (manifest,baseline,predictions,gold):validate_seal(packet)
    for packet in (baseline,predictions,gold):
        if packet.get('manifest_id')!=manifest['id'] or packet.get('revision')!=manifest['revision']:raise ValueError('scope_mismatch')
    def keyed(packet):
        rows={r['sample_id']:r for r in packet['records']}
        if len(rows)!=len(packet['records']):raise ValueError('duplicate_sample')
        return rows
    selected=keyed(manifest); old=keyed(baseline); pred=keyed(predictions); labels=keyed(gold)
    if any(set(a)-set(selected) for a in (old,pred,labels)):raise ValueError('unexpected_sample')
    rows=[]
    for sid,sel in selected.items():
        p=pred.get(sid);g=labels.get(sid);b=old.get(sid,{})
        for r in (p,g):
            if r is not None and any(r.get(k)!=sel.get(k) for k in ('source_digest','page_no','layout_revision')):raise ValueError('identity_mismatch')
        if p and p.get('detection_signal','NOT_RUN') not in ALLOWED:raise ValueError('invalid_detection_signal')
        signal=coverage_decision(p) if p else 'NOT_RUN'
        row=dict(sample_id=sid,arm=sel['arm'],signal=signal,declared_complete=signal=='SUPPORTED',defect=None,baseline_defect=None)
        if not g or g.get('label_status') in (None,'uncertain') or not p or b.get('status')!='FROZEN':rows.append(row);continue
        truth={**g,'sample_id':sid}; old_events=b['stages']['effective']['events'];cur=p.get('events',[])
        before=score_case(truth,{**sel,'events':old_events,'functional_state':sel['state']})
        after=score_case(truth,{**sel,'events':cur,'functional_state':'READY' if row['declared_complete'] else 'REVIEW_REQUIRED'})
        base_events=Counter(event_key(e) for e in old_events);new_events=Counter(event_key(e) for e in cur);verified=Counter(event_key(e) for e in g['events'])
        additions=new_events-base_events;missing_before=verified-base_events
        # Precision on only a complete visual annotation; partial truth cannot adjudicate all proposals.
        complete=g['label_status'] in ('complete_readable','nonattendance_confirmed')
        physical=g.get('omission_boxes',[]);candidate_boxes=p.get('candidate_boxes',[])
        # Localization checks missed baseline evidence, with separate semantic recovery/closure metrics.
        row.update(defect=after['defect'],baseline_defect=before['defect'],baseline_missing=before['missing'],detection_signal=p.get('detection_signal','NOT_RUN'),missing=after['missing'],extra=after['confirmed_extra'],proposed=sum(additions.values()) if complete else 0,correct_proposed=sum((additions&missing_before).values()) if complete else 0,lost_events=sum(((verified&base_events)-(verified&new_events)).values()),physical_gold=len(physical),localized=matched_boxes(physical,candidate_boxes))
        rows.append(row)
    detection=summarize([dict(r,defect=r.get('baseline_defect'),missing=r.get('baseline_missing',0),signal=r.get('detection_signal','NOT_RUN')) for r in rows]);overall=summarize(rows);random=summarize([r for r in rows if r['arm']=='random_ready']);baseline_defects=sum(r['baseline_defect'] is True for r in rows);exact=sum(r['baseline_defect'] is False for r in rows)
    c=overall['counts']; rc=random['counts']; n=rc.get('ready',0);zero=(n>=299 and rc.get('false_ready',0)==0 and rc.get('unknown_ready',0)==0)
    targets=dict(defective_pages_50=baseline_defects>=50,control_pages_50=exact>=50,physical_omissions_50=c.get('physical_gold',0)>=50,suspect_recall_95=(detection['detection_recall'] or 0)>=.95,localization_80=(overall['physical_recall'] or 0)>=.8,random_ready_299_zero=zero,no_lost_events=c.get('lost_events',0)==0)
    # Cluster correlation and labeling holdouts cannot be asserted by software.
    return sealed(dict(schema=SCHEMA,manifest_id=manifest['id'],revision=manifest['revision'],rows=rows,overall=overall,detection_before_recovery=detection,random_ready=random,targets=targets,acceptance='REQUIRES_INDEPENDENT_REVIEW' if all(targets.values()) else 'INCONCLUSIVE_OR_FAILED',iid_zero_error_bound_illustrative=zero_error_bound(n) if zero else None,notes='no production admission; bound is illustrative, not a population guarantee; source/family clustering and exposure need adjudication'))


def render_blind(blind, sources, output, start, stop):
    """Render exact source PDFs, without the predictions or OCR overlays."""
    import pymupdf

    output.mkdir(parents=True, exist_ok=True)
    receipts = []
    for r in blind['records'][start:stop]:
        sid, sha = r['sample_id'], r['source_digest']
        if not digest(sha):
            raise ValueError('invalid_source_digest')
        pdf = sources / f'{sha}.pdf'
        if not pdf.exists() or file_digest(pdf) != sha:
            receipts.append(dict(sample_id=sid, status='HOLD_SOURCE'))
            continue
        with pymupdf.open(pdf) as doc:
            page = doc[int(r['page_no'])-1]
            path = output / f'{sid}.png'
            pix = page.get_pixmap(matrix=pymupdf.Matrix(3, 3), alpha=False)
            if path.exists():
                raise FileExistsError(path)
            pix.save(path)
            receipts.append(dict(sample_id=sid, status='RENDERED', source_digest=sha,
                                 page_no=r['page_no'], raster_sha256=file_digest(path),
                                 pdf_rotation=page.rotation, width=pix.width, height=pix.height))
    return sealed(dict(schema=SCHEMA, manifest_id=blind['manifest_id'], records=receipts))


def main():
    p=argparse.ArgumentParser(description=__doc__);sub=p.add_subparsers(dest='command',required=True)
    f=sub.add_parser('freeze');f.add_argument('--workspace',type=Path,required=True);f.add_argument('--revision',type=int,required=True);f.add_argument('--exclude',type=Path,action='append',required=True);f.add_argument('--out',type=Path,required=True);f.add_argument('--ready',type=int,default=299);f.add_argument('--challenge',type=int,default=100)
    e=sub.add_parser('evaluate');
    for arg in ('manifest','baseline','predictions','gold','out'):e.add_argument('--'+arg,type=Path,required=True)
    h=sub.add_parser('historical');h.add_argument('--root',type=Path,required=True);h.add_argument('--out',type=Path,required=True)
    r=sub.add_parser('render');r.add_argument('--blind',type=Path,required=True);r.add_argument('--sources',type=Path,required=True);r.add_argument('--out',type=Path,required=True);r.add_argument('--start',type=int,required=True);r.add_argument('--stop',type=int,required=True)
    a=p.parse_args()
    if a.command=='render':
        receipt=render_blind(json.loads(a.blind.read_bytes()),a.sources,a.out,a.start,a.stop);save(a.out/'receipt.json',receipt);print(Counter(x['status'] for x in receipt['records']))
    elif a.command=='freeze':
        m,b,v=freeze(a.workspace,a.revision,a.exclude,a.ready,a.challenge);save(a.out/'manifest.json',m);save(a.out/'baseline-sealed.json',b);save(a.out/'blind.json',v);print(dict(selected=len(m['records']),arms=Counter(r['arm'] for r in m['records']),predictions=Counter(r['status'] for r in b['records'])))
    elif a.command=='evaluate':
        report=evaluate(*(json.loads(x.read_bytes()) for x in (a.manifest,a.baseline,a.predictions,a.gold)));save(a.out,report);print(report['acceptance'],report['targets'])
    else:
        report=historical(a.root/'m5-phase1-v1/evidence.json',a.root/'regression-missing-visual-bboxes-v1.json',a.root/'regression-missing-visual-bboxes-comparison-v1.json');save(a.out,report);print(report['overall'],report['physical_development'])

if __name__=='__main__':main()
