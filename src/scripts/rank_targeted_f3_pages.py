"""Rank newly scoped pages by contextual OCR literals absent Parsed/Effective.

Uses current frozen layout only; render only a bounded source-disjoint top set
for geometry proof. Does not read clocks from PDF or perform OCR.
"""
import argparse
from collections import Counter, defaultdict
from contextlib import closing
import json
import logging
from pathlib import Path
import time
import zlib

from _bootstrap import bootstrap
bootstrap()
from core.drive.logging_utils import setup_logging
from core.pipeline.fingerprints import fingerprint,file_digest
from core.documents import ocr_recovery_policy
from core.integration.revision_values import event_attributes
from core.workspace import analyze_documents as analysis
from core.workspace import orientation_binding as binding
from preflight_targeted_ocr import load_scoped,physical_identity,require
from run_proof_aware_targeted_ocr import clock_context_index,verified_json
from attest_targeted_ocr_frame import controls,contact_sheet

LOG=logging.getLogger(__name__)
SCHEMA='nursind.targeted_ocr.high_yield_rank.v1'


def contextual_candidates(page,parsed):
    layout=page['integration_context']['spatial_context']
    context=clock_context_index(page,layout)
    originals={w['word_index']:w for w in layout['words']}
    effective=Counter()
    for e in page['entities']:
        if e.get('type')=='event' and not e.get('excluded'):
            a=event_attributes(e);effective[(a['date'],a['time'],a['direction'])]+=1
    exact=defaultdict(list);ambiguous=[]
    low={c['word_index']:c for c in ocr_recovery_policy.candidates(layout)}
    for idx,ctx in context.items():
        w=originals[idx];raw=str(w['text']).strip()
        clock=ocr_recovery_policy.explicit_clock(raw,exact=True)
        if clock and clock[3] and clock[1]!=24:
            k=(f"{ctx['printed_period']}-{int(ctx['printed_day_cell']):02}",
               f'{clock[1]:02}:{clock[2]:02}',clock[0])
            exact[k].append(dict(word_index=idx,layout_bbox=[w[k] for k in ('x0','y0','x1','y1')],
                                  literal=k,context=ctx,confidence=w.get('confidence')))
        elif idx in low:
            ambiguous.append(dict(word_index=idx,layout_bbox=[w[k] for k in ('x0','y0','x1','y1')],
                context=ctx,confidence=w.get('confidence'),reason=low[idx]['reason'],
                action='LOCAL_OCR_ONLY_IF_EXACT_TRACE_AND_PRIOR_GUARDS',physical_proof=False))
    findings=[];counts=Counter(contextual_words=len(context),ambiguous_clock_context=len(ambiguous))
    for k,occ in exact.items():
        n=len(occ);raw_n=min(n,parsed[k]);eff_n=min(n,effective[k])
        counts['exact_contextual_literal']+=n;counts['already_effective']+=eff_n
        missing=n-eff_n
        if not missing:continue
        # Do not choose an arbitrary physical duplicate when only some copies
        # are represented. Preserve all potential anchors and multiplicity.
        not_parsed=max(0,n-max(raw_n,eff_n))
        composition=max(0,missing-not_parsed)
        counts['candidate_parser_missing']+=not_parsed;counts['candidate_effective_only_missing']+=composition
        findings.append(dict(literal=k,multiplicity=n,missing_effective=missing,
            potential_parser_missing=not_parsed,potential_composition_missing=composition,
            source_occurrences=occ,physical_attribution='UNAMBIGUOUS' if n==1 else 'DUPLICATE_HYPOTHESIS',
            action='PARSER_SHADOW_RECHECK_NOT_OCR' if not_parsed else 'COMPOSITION_RECHECK',
            confirmed=False))
    return dict(counts),findings,ambiguous


def rank(runs,scope,scope_sha,source_ledger,frame_report,previous_frame,revision,out,max_pages=5,remaining_after=None):
    _,rows=load_scoped(scope,scope_sha,revision,source_ledger)
    meta=verified_json(frame_report);prev=verified_json(previous_frame)
    require(meta['ledger_sha256']==scope_sha and meta['revision']==revision and
            prev['scope_ledger_sha']==scope_sha and prev['revision']==revision,'scope_frame_lineage')
    metadata={(r['lot'],r['ref']):r for r in meta['frame_screen']['records']}
    excluded={r['source_digest'] for r in prev['records']}
    eligible=[r for r,_ in rows if metadata[r['lot'],r['page_ref']]['status']=='HOLD_EXPLICIT_FRAME_MISSING'
        and metadata[r['lot'],r['page_ref']]['deskew'] in (None,0,False)]
    previous=None
    if remaining_after:
        previous=verified_json(remaining_after)
        require(previous['schema']==SCHEMA and previous['scope_sha']==scope_sha and
            previous['frame_report_id']==meta['id'] and previous['excluded_prior_frame_report_id']==prev['id']
            and previous['revision']==revision,'prior rank identity mismatch')
        done={(r['source_digest'],r['page_no']) for r in previous['pages']}
        exposed={(r['source_digest'],r['page_no']) for r in prev['records']}
        require(not done&exposed,'prior rank overlaps prior frame pilot')
        chosen=[r for r in eligible if physical_identity(r) not in done|exposed]
    else:
        chosen=[r for r in eligible if r['source_digest'] not in excluded]
    LOG.info('F3 new-page ranking %d eligible metadata pages after exact exclusions',len(chosen))
    workspace=runs/'.workspace.sqlite';results=[];start=time.monotonic()
    with closing(analysis.read_db(workspace)) as db:
        require(analysis.Workspace._revision(db)==revision,'workspace_revision_changed')
        for idx,r in enumerate(chosen,1):
            key=r['lot'],r['page_ref'];m=metadata[key]
            raw=db.execute('select payload from detail_projection where lot=? and ref=?',key).fetchone()
            status='HOLD_EXACT_PAGE'
            try:
                require(raw is not None,'missing detail')
                page=json.loads(zlib.decompress(raw[0]))['page'];pr=page['page_record'];layout=page['integration_context']['spatial_context']
                require((pr['source_digest'],int(pr['page_no']))==physical_identity(r) and
                    page['geometry']['layout_revision']==m['layout_revision']==fingerprint(layout)
                    and page['geometry'].get('rotation_ccw') is None and layout.get('rotation_ccw') is None
                    and not layout.get('ocr_deskew_degrees'),'source/layout/transform_changed')
                parsed=Counter(tuple(x) for x in db.execute("select date,time,direction from parsed_entities where lot=? and ref=? and kind='event'",key))
                counts,findings,ambiguous=contextual_candidates(page,parsed)
                status='CONTEXTUAL_CANDIDATES' if findings or ambiguous else 'NO_POSITIVE_CONTEXT'
                results.append(dict(lot=key[0],ref=key[1],source_digest=r['source_digest'],page_no=r['original_page'],
                    layout_revision=m['layout_revision'],page_sha=fingerprint(page),status=status,counts=counts,
                    page_kind=pr.get('page_kind'),rows_considered=pr.get('rows_considered'),
                    functional_state=page['quality'].get('functional_state'),
                    literal_findings=findings,ambiguous_candidates=ambiguous))
            except (ValueError,TypeError,KeyError,IndexError) as exc:
                results.append(dict(lot=key[0],ref=key[1],source_digest=r['source_digest'],page_no=r['original_page'],
                    status=status,error=str(exc)[:160],counts={}))
            if idx%20==0 or idx==len(chosen):
                elapsed=time.monotonic()-start
                LOG.info('F3 rank %d/%d metadata pages %.1fs',idx,len(chosen),elapsed)
        require(analysis.Workspace._revision(db)==revision,'workspace_revision_changed')
    top=[];seen=set()
    ordered=sorted(results,key=lambda r:(-r['counts'].get('candidate_parser_missing',0),
        -r['counts'].get('ambiguous_clock_context',0),r['lot'],r['ref']))
    for r in ordered:
        if r['source_digest'] in seen or not r['counts'].get('candidate_parser_missing',0):continue
        seen.add(r['source_digest']);top.append(r)
        if len(top)==max_pages:break
    report=dict(schema=SCHEMA,revision=revision,scope_sha=scope_sha,frame_report_id=meta['id'],
        excluded_prior_frame_report_id=prev['id'],prior_rank_id=previous['id'] if previous else None,publication='DIAGNOSTIC_ONLY',new_ocr_calls=0,
        screened=len(results),pages=results,selected=top,counts=dict(Counter(r['status'] for r in results)),
        selected_candidate_parser_missing=sum(r['counts'].get('candidate_parser_missing',0) for r in top),
        selected_ambiguous_clock_context=sum(r['counts'].get('ambiguous_clock_context',0) for r in top))
    if previous:
        combined=[*previous['pages'],*results]
        require(len({(r['source_digest'],r['page_no']) for r in combined})==len(combined),
                'duplicate physical assignment across rank slices')
        require(len(combined)+len(exposed)==len(eligible),'aggregate eligible coverage mismatch')
        sources=defaultdict(list);totals=Counter()
        for r in combined:
            c=Counter(r['counts'])
            # Conservative lower bound when equal literals repeat: a low-
            # confidence copy could be the one missing, so do not allocate it.
            high=0
            for f in r.get('literal_findings',[]):
                lows=sum(not isinstance(o['confidence'],(float,int)) or
                         o['confidence']<ocr_recovery_policy.LOW_CONFIDENCE
                         for o in f['source_occurrences'])
                high+=max(0,f['potential_parser_missing']-lows)
            c['high_confidence_parser_missing_lower_bound']=high
            totals.update(c)
            if c['candidate_parser_missing'] or c['ambiguous_clock_context']:
                sources[r['source_digest']].append(dict(lot=r['lot'],ref=r['ref'],page_no=r['page_no'],
                    page_kind=r.get('page_kind'),rows_considered=r.get('rows_considered'),counts=dict(c),
                    literal_findings=r.get('literal_findings',[]),ambiguous_candidates=r.get('ambiguous_candidates',[])))
        report['aggregate']=dict(eligible_without_deskew=len(eligible),scanned=len(combined),
            excluded_exact_prior_frames=len(exposed),excluded_deskew_or_other=len(rows)-len(eligible),
            counts=dict(totals),source_groups=dict(sources),publication='DIAGNOSTIC_ONLY',
            confirmed_recoveries=0,no_pdf_or_ocr=True,
            prior_rank_id=previous['id'],new_rank_pages=len(results))
    report['id']=fingerprint(report)
    return report


def attest(runs,rank_report,out,revision):
    workspace=runs/'.workspace.sqlite';records=[]
    # Only the sealed top candidates; source-disjoint, no extra render on HOLD.
    for idx,r in enumerate(rank_report['selected'],1):
        LOG.info('F3 ranked frame proof %d/%d',idx,len(rank_report['selected']))
        rec={k:r[k] for k in ('lot','ref','source_digest','page_no','page_sha','layout_revision','counts')}
        try:
            with closing(analysis.read_db(workspace)) as db:
                raw=db.execute('select payload from detail_projection where lot=? and ref=?',(r['lot'],r['ref'])).fetchone()
                page=json.loads(zlib.decompress(raw[0]))['page'];layout=page['integration_context']['spatial_context']
                require(analysis.Workspace._revision(db)==revision and fingerprint(page)==r['page_sha'],'rank_page_changed')
                proof=binding.prove(workspace,db,r['lot'],page);rec['proof']=proof
                if proof['rotation_ccw_resolved']!=0:
                    rec['status']='HOLD_ORIENTATION_PROOF'
                else:
                    excluded={o['word_index'] for f in r['literal_findings'] for o in f['source_occurrences']}
                    excluded.update(a['word_index'] for a in r['ambiguous_candidates'])
                    tokens=controls(layout,excluded)
                    if len(tokens)!=4:rec['status']='HOLD_FOUR_SEPARATED_CONTROLS_UNAVAILABLE'
                    else:
                        path=out/(fingerprint([r['lot'],r['ref']])[:16]+'-controls.png')
                        rec['controls']=contact_sheet(workspace,page,layout,tokens,path)
                        rec['contact_sheet']=str(path);rec['contact_sha']=file_digest(path)
                        rec['status']='HOLD_INDEPENDENT_CONTROL_ATTESTATION_PENDING'
        except (ValueError,TypeError,KeyError,OSError,RuntimeError) as exc:
            rec.update(status='HOLD_EXACT_INPUT',reason=str(exc)[:160])
        rec['id']=fingerprint(rec)
        path=out/(fingerprint([r['lot'],r['ref']])[:16]+'-frame.json')
        with path.open('x',encoding='utf-8') as f:json.dump(rec,f,ensure_ascii=False,indent=2)
        records.append(rec)
    report=dict(schema='nursind.targeted_ocr.high_yield_frame_pilot.v1',revision=revision,
        rank_report_id=rank_report['id'],publication='DIAGNOSTIC_ONLY',new_ocr_calls=0,
        records=records,counts=dict(Counter(r['status'] for r in records)))
    report['id']=fingerprint(report)
    return report


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--runs',type=Path,default=Path('runs'))
    for name in ('scope','source-ledger','frame-report','previous-frame','out'):p.add_argument('--'+name,type=Path,required=True)
    p.add_argument('--scope-sha',required=True);p.add_argument('--revision',type=int,required=True)
    p.add_argument('--max-pages',type=int,default=5);p.add_argument('--attest',action='store_true')
    p.add_argument('--remaining-after',type=Path,help='Exact prior rank report; metadata-only remaining physical pages')
    p.add_argument('--json',action='store_true');p.add_argument('--verbose',action='store_true')
    a=p.parse_args();setup_logging(verbose=a.verbose);start=time.monotonic()
    require(1<=a.max_pages<=5 and a.out.resolve().is_relative_to((a.runs/'diagnostics').resolve()) and not a.out.exists(),'fresh bounded diagnostics required')
    require(not (a.remaining_after and a.attest),'remaining rank must be metadata-only')
    a.out.mkdir(parents=True)
    r=rank(a.runs,a.scope,a.scope_sha,a.source_ledger,a.frame_report,a.previous_frame,a.revision,a.out,a.max_pages,a.remaining_after)
    (a.out/'ranking.json').write_text(json.dumps(r,ensure_ascii=False,indent=2),encoding='utf-8')
    LOG.info('F3 rank complete %d pages, %d selected, %d parser-candidate literals, %d ambiguous',
             r['screened'],len(r['selected']),r['selected_candidate_parser_missing'],r['selected_ambiguous_clock_context'])
    if a.attest:
        f=attest(a.runs,r,a.out,a.revision)
        (a.out/'frame-report.json').write_text(json.dumps(f,ensure_ascii=False,indent=2),encoding='utf-8')
        LOG.info('F3 geometry-only top proof: %s',f['counts'])
    LOG.info('F3 rank/proof COMPLETE %.1fs | %s',time.monotonic()-start,a.out)
    print(json.dumps(r,ensure_ascii=False) if a.json else f"F3 rank {r['screened']} pages, top {len(r['selected'])}, "
           f"{r['selected_candidate_parser_missing']} potential parser literals, {r['selected_ambiguous_clock_context']} ambiguous | {a.out}")


if __name__=='__main__':main()
