"""Acceptance bridge: candidate seal, independent gold seal, adjudication, evaluation."""
import argparse
import json
from pathlib import Path
from core.drive.logging_utils import setup_logging
from core.pipeline.progress import progress_operation
from core.punch_coverage.benchmarks.coverage_acceptance import save, evaluate, validate_seal, sealed


def load(p):return json.loads(p.read_bytes())


def validate_evaluation_frames(pred,gold):
    from core.punch_coverage.benchmarks.acceptance_bridge_candidate import PDF_FRAME, keyed, need
    labels=keyed(gold)
    for sid,row in keyed(pred).items():
        if not row.get('candidate_boxes'):continue
        need(row.get('coordinate_frame')==PDF_FRAME and row.get('localization_frame_verified') is True,'candidate_frame_unverified')
        label=labels.get(sid)
        if label and label.get('omission_boxes'):
            need(label.get('coordinate_frame')==PDF_FRAME and row['pdf_rotation']==label['pdf_rotation'],'evaluation_frame_mismatch')
            need(all(abs(a*3-b)<=2 for a,b in zip(row['pdf_render_size'],label['raster_dimensions'])),'evaluation_raster_dimensions_mismatch')


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__);sub=p.add_subparsers(dest='command',required=True)
    c=sub.add_parser('candidate')
    for name in ('manifest','baseline','workspace','sources','out'):c.add_argument('--'+name,type=Path,required=True)
    c.add_argument('--visual',type=Path,action='append',default=[]);c.add_argument('--replay',type=Path,action='append',default=[]);c.add_argument('--obligations',type=Path);c.add_argument('--allow-partial',action='store_true');c.add_argument('--limit',type=int)
    g=sub.add_parser('seal-gold')
    for name in ('manifest','annotations','sources','out'):g.add_argument('--'+name,type=Path,required=True)
    g.add_argument('--annotations-finished',action='store_true',required=True)
    a=sub.add_parser('adjudicate')
    for name in ('manifest','baseline','raw-gold','out'):a.add_argument('--'+name,type=Path,required=True)
    e=sub.add_parser('evaluate')
    for name in ('manifest','baseline','predictions','gold','out'):e.add_argument('--'+name,type=Path,required=True)
    for parser in (c,g,a,e):parser.add_argument('--json',action='store_true');parser.add_argument('--verbose',action='store_true')
    opt=p.parse_args(argv);setup_logging(opt.verbose)
    with progress_operation(f'Acceptance bridge | {opt.command}') as progress:
        if opt.command=='candidate':
            from core.punch_coverage.benchmarks.acceptance_bridge_candidate import candidate_packet
            result=candidate_packet(load(opt.manifest),load(opt.baseline),opt.workspace,opt.sources,opt.visual,opt.replay,opt.obligations,allow_partial=opt.allow_partial,limit=opt.limit)
        elif opt.command=='seal-gold':
            from core.punch_coverage.benchmarks.acceptance_bridge_gold import seal_annotations
            result=seal_annotations(load(opt.manifest),opt.annotations,opt.sources,annotations_finished=opt.annotations_finished)
        elif opt.command=='adjudicate':
            from core.punch_coverage.benchmarks.acceptance_bridge_gold import adjudicate
            result=adjudicate(load(opt.manifest),load(opt.baseline),load(opt.raw_gold))
        else:
            m,b,pred,gold=(load(x) for x in (opt.manifest,opt.baseline,opt.predictions,opt.gold));validate_seal(pred);validate_seal(gold)
            if pred.get('baseline_id')!=b['id'] or gold.get('baseline_id')!=b['id'] or gold.get('mode')!='GOLD_ADJUDICATED':raise ValueError('bridge_evaluation_scope_mismatch')
            validate_evaluation_frames(pred,gold)
            # Partial candidate packets are deliberately diagnostic only; evaluator never certifies production coverage.
            report=evaluate(m,b,pred,gold)
            result={k:v for k,v in report.items() if k!='id'}
            result.update(candidate_id=pred['id'],gold_id=gold['id'],candidate_mode=pred.get('mode'),certification='NOT_CERTIFIED')
            if pred.get('mode')!='FULL_PROPOSAL_ONLY':result['acceptance']='INCONCLUSIVE_PARTIAL_DIAGNOSTIC_ONLY'
            result=sealed(result)
        save(opt.out,result);progress.finish(details=f'id={result["id"]} | output={opt.out}')
    if opt.json:print(json.dumps(result,ensure_ascii=False,indent=2))
    else:print(f"Acceptance {opt.command}: {result.get('mode') or result['acceptance']}, records={len(result.get('records',result.get('rows',[])))}, output={opt.out}")
    return 0
