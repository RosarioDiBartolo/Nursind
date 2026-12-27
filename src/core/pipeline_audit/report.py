"""Aggregate confirmed gold impact, potential candidates and proposal-only backlog."""
from collections import Counter,defaultdict
import json
from pathlib import Path
from core.drive.fs_utils import atomic_output
from core.pipeline.fingerprints import fingerprint
from core.punch_coverage.benchmarks.coverage_acceptance import sealed
from core.pipeline_audit.signatures import definitions,CATALOG
from core.pipeline_audit.journal import SCHEMA

BACKLOG={
 'FROZEN_PARSE_RECOVERABLE':('Inspect verified frozen OCR parser recovery; isolate exact parser rule and regression',
     'Replay exact affected pages on same OCR, then census signature; no automatic adoption'),
 'EFFECTIVE_REPRESENTATION_LOSS':('Inspect composition/overlay identity and accepted source protection',
     'Recompose isolated exact pages; prove unchanged prior events/source lineage'),
 'OCR_NO_TOKEN_AT_PRINTED_OCCURRENCE':('Recover the verified physically missed original token/region',
     'Bounded source-bound ROI only; independent physical reading and parser replay required'),
 'UNRESOLVED_OCR_OR_PARSE':('Determine whether OCR recognition, date/row association, or parser omitted occurrence',
     'Inspect exact gold bbox and OCR/row evidence; no blind region OCR or parser changes'),
 'UNRESOLVED_EXTRA_OR_WRONG_OCCURRENCE':('Verify exact false occurrence or duplicate and its mechanism',
     'Protect manual/AI review and establish literal/physical proof before correction'),
 'SOURCE_PROOF_UNAVAILABLE':('Restore exact source/layout/provenance or retain HOLD',
     'No recovery or publication until identity verified')
}


def report(db,identity,upstream,scope,global_total,stats):
    cohorts=defaultdict(Counter);producer_counts=defaultdict(Counter);causes=defaultdict(Counter)
    primary_pages=defaultdict(set);confirmed_pages=defaultdict(set);candidate_pages=defaultdict(set)
    signatures=defaultdict(Counter);review_counts=Counter();regressions=[];packet_groups=defaultdict(list)
    review_manifest=[]
    page_map={}
    for lot,ref,raw in db.execute('select lot,ref,payload from pages'):
        p=json.loads(raw);page_map[(lot,ref)]=p;cohort=p['cohort'];c=cohorts[cohort]
        c['pages']+=1;c[p['status']]+=1
        for stage,status in p.get('components',{}).items():producer_counts[stage][status]+=1
        if p.get('replay_raw_semantic_change_discrepancy'):c['replay_raw_semantic_change_discrepancy']+=1
        for key,val in p.get('consequences',{}).items():
            if val is True:c[key]+=1
        for stage,m in p.get('metrics',{}).items():
            c[stage+'_scored']+=1
            for k in ('expected','matched','missing','confirmed_extra','unadjudicated_extra'):
                c[stage+'_'+k]+=m[k]
    for lot,ref,primary,confidence,raw in db.execute('select lot,ref,primary_cause,confidence,payload from findings'):
        f=json.loads(raw); p=page_map[(lot,ref)];causes[primary]['findings']+=1
        causes[primary][confidence]+=1;primary_pages[primary].add((lot,ref))
        for flag,flag_value in f['flags'].items():
            if flag_value is True:causes[primary][flag]+=1
        if confidence!='HOLD_HISTORICAL_DIFFERENCE':
            confirmed_pages[primary].add((lot,ref))
            regressions.append(dict(finding_id=f['finding_id'],lot=lot,ref=ref,
                source_digest=p['source_digest'],layout_revision=p['layout_revision'],primary=primary,
                occurrence=f['occurrence'],flags=f['flags'],evidence=f['evidence'],
                gold_id=p.get('gold_id'),require_exact_independent_literal=True,
                requirement='do_not_duplicate_or_lose_previously_verified_events',
                publication='PROPOSAL_ONLY'))
    for lot,ref,sid,n,state in db.execute('select lot,ref,signature_id,count,status from signatures'):
        p=page_map[(lot,ref)];sig=signatures[sid]
        sig['pages']+=1;sig['occurrences']+=n;sig[state+'_pages']+=1
        if p['cohort']!='UNLABELED_GLOBAL':
            sig['gold_audit_pages']+=1
            sig['pages_overlapping_independent_defect']+=bool(p.get('consequences',{}).get('effective_defect'))
        else:sig['unlabeled_global_pages']+=1
        if state=='POTENTIAL_ONLY':
            candidate_pages[CATALOG[sid][2]].add((lot,ref))
    backlog=[]
    for k in sorted(set(causes)|set(candidate_pages)):
        task,plan=BACKLOG.get(k,('Verify structural/physical evidence','Retain HOLD; no inferred recovery'))
        # Gold confirmation is not extrapolated. Candidate signature overlap is descriptive only.
        backlog.append(dict(primary=k,independent_findings=dict(causes[k]),
            independently_affected_pages=len(confirmed_pages[k]),historical_or_bound_affected_pages=len(primary_pages[k]),
            potential_signature_pages=len(candidate_pages[k]),
            relevant_signatures=[s for s,v in CATALOG.items() if v[2]==k],
            recommended_task=task,selective_plan=plan,publication='PROPOSAL_ONLY'))
    for lot,ref,status,raw in db.execute('select lot,ref,status,payload from review_exports'):
        r=json.loads(raw);review_counts[status]+=1
        payload=r.pop('observation_payload',None);review_manifest.append(r)
        if payload:packet_groups[(lot,r['gold_id'])].append(payload)
    packets=[]
    for (lot,gold),pages in sorted(packet_groups.items()):
        source=pages[0]['source'];packet=dict(schema='nursind.observations.v2',source=source,
                                            pages=[p['pages'][0] for p in pages])
        packets.append(dict(lot=lot,gold_id=gold,payload=packet,packet_sha=fingerprint(packet),
                            authorization='REQUIRES_CANONICAL_REVIEW_PACKAGE_AND_EXPLICIT_APPROVAL'))
    complete_gold=sum(c['pages'] for name,c in cohorts.items() if name!='UNLABELED_GLOBAL')
    report=sealed(dict(schema=SCHEMA,identity=identity,scope=scope,upstream=upstream,
        coverage=dict(workspace_pages=global_total,audited_pages=len(page_map),gold_audited=complete_gold,
                      full_global_census=len(page_map)==global_total,coverage_certified=False),
        datasets=[json.loads(r[0]) for r in db.execute('select payload from datasets')],
        cohorts={k:dict(v) for k,v in cohorts.items()},producer_status={k:dict(v) for k,v in producer_counts.items()},
        signatures=[dict(d,impact=dict(signatures[d['signature_id']])) for d in definitions()],
        backlog=backlog,review_export_counts=dict(review_counts),counts=stats,publication='PROPOSAL_ONLY',
        prevalence_estimate=None,reason='All existing gold is exposed; challenge strata are enriched, and random READY cluster arm is not a uniform page sample. Counts are historical audited scope only.'))
    return report,regressions,review_manifest,packets


def output_json(path,data):
    with atomic_output(path,'w',encoding='utf-8') as f:json.dump(data,f,ensure_ascii=False,indent=2)


def publish(out,summary,regressions,review,packets,exposure):
    root=out.parent
    output_json(root/'audit-report.json',summary)
    output_json(root/'reports'/f"{summary['id']}.json",summary)
    output_json(root/'regression-cases.json',sealed(dict(schema='nursind.pipeline_audit.regression.v1',
        audit_id=summary['id'],records=regressions,publication='PROPOSAL_ONLY')))
    output_json(root/'review-proposals.json',sealed(dict(schema='nursind.pipeline_audit.review.v1',
        audit_id=summary['id'],manifest=review,packets=packets,
        authorization='NONE_GRANTED',publication='PROPOSAL_ONLY')))
    output_json(root/'dataset-exposure.json',sealed(dict(schema='nursind.pipeline_audit.exposure.v1',
        audit_id=summary['id'],records=exposure,role='future_holdout_exclusion')))
    lines=['# Pipeline Audit & Evaluation',f"Audit: {summary['id']}",'',
        f"Audited {summary['coverage']['audited_pages']:,}/{summary['coverage']['workspace_pages']:,} pages; "
        f"{summary['coverage']['gold_audited']} gold cases. Production remains unchanged.",'',
        '## Cohorts (no prevalence extrapolation)']
    for k,v in summary['cohorts'].items():
        lines.append(f"- {k}: {v['pages']} pages, Effective scored {v.get('effective_scored',0)}, "
                     f"missing {v.get('effective_missing',0)}, extras {v.get('effective_confirmed_extra',0)}, "
                     f"false READY {v.get('false_ready',0)}.")
    lines.extend(['','## Confirmed mechanisms / unresolved causes and potential candidate pages'])
    for item in summary['backlog']:
        lines.append(f"- {item['primary']}: {item['independently_affected_pages']} independent pages; "
            f"{item['potential_signature_pages']} potential signature pages. {item['recommended_task']}.")
    lines.extend(['','## Component availability'])
    for k,v in summary['producer_status'].items():lines.append(f"- {k}: {v}")
    lines.extend(['','## Proposal-only review export',
                  str(summary['review_export_counts']),
                  'No batch authorization, activation, source staging or live publication.'])
    with atomic_output(root/'audit-report.md','w',encoding='utf-8') as f:f.write('\n'.join(lines)+'\n')
