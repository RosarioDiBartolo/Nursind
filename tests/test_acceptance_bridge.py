import json
from hashlib import sha256
from pathlib import Path
import pytest
import pymupdf

from core.pipeline.fingerprints import file_digest
from core.punch_coverage.contract import FRAME
from core.punch_coverage.benchmarks.coverage_acceptance import SCHEMA, sealed, save, render_blind, evaluate, validate_seal
from core.punch_coverage.benchmarks import acceptance_bridge_candidate as c
from core.punch_coverage.benchmarks import acceptance_bridge_gold as g


def test_bound_signal_distinguishes_holds_and_inverts_without_duplicate_credit():
    i=dict(lot='L',ref='d#p1',source_digest='a'*64,page_no=1,page_sha='b'*64,layout_revision='c'*64,rotation_ccw=90,frame=FRAME,width=100,height=200,frame_verified=True)
    hold=dict(id='h',evidence_id='h',status='INDETERMINATE',reason='page_coverage_unattested',bbox=None)
    item=dict(id='r',evidence_id='e',status='OPEN',reason='no_token_ink',bbox=[.1,.2,.3,.4])
    def row(items):
        status='UNRESOLVED' if any(r['status']=='OPEN' for r in items) else 'INDETERMINATE'
        return status,'sha',c.cov.pack(dict(identity=i,status=status,publication='PROPOSAL_ONLY',coverage_complete_claimed=False,obligations=items))
    assert c.obligation_signal(row([hold]),i,'sha',True)[0]=='INDETERMINATE'
    signal,regions,boxes,stats=c.obligation_signal(row([hold,item,dict(item,id='r2')]),i,'sha',True)
    assert signal=='SUSPECT' and len(regions)==2 and len(boxes)==1
    assert boxes[0]==pytest.approx([.6,.1,.8,.3])
    assert c.obligation_signal(row([item]),i,'sha',False)[2:]==([],dict(unbound=1,localized=0,indeterminate=0))
    with pytest.raises(ValueError,match='detail_mismatch'):c.obligation_signal(row([item]),i,'wrong',True)


def test_omission_attribution_multiset_and_missing_boxes():
    e=dict(date='2025-01-01',time='10:00',direction='E')
    other=dict(e,time='11:00');later=dict(e,time='12:00')
    truth=dict(label_status='complete_readable',events=[dict(e,bbox=[.1,.1,.2,.2]),dict(e,bbox=[.2,.2,.3,.3]),dict(other,bbox=[.3,.3,.4,.4]),dict(later,bbox=None)])
    old=dict(status='FROZEN',stages=dict(effective=dict(events=[e])))
    boxes,counts=g.omitted_boxes(truth,old)
    assert boxes==[[.3,.3,.4,.4]] and counts==dict(semantic_missing=3,ambiguous_occurrence_attribution=1,localized_gold=1,missing_physical_bbox=1)
    assert g.omitted_boxes(dict(truth,label_status='uncertain'),old)[0]==[]
    assert g.omitted_boxes(truth,dict(status='HOLD_IDENTITY'))[0]==[]


def test_gold_receipt_scope_missing_annotations_and_candidate_evaluation(tmp_path):
    source=tmp_path/'sources';source.mkdir();tmp=source/'temp.pdf'
    with pymupdf.open() as pdf:
        pdf.new_page(width=100,height=200);pdf.save(tmp)
    sha=file_digest(tmp);tmp.rename(source/(sha+'.pdf'))
    a=dict(sample_id='astra-0000',source_digest=sha,page_no=1,layout_revision='l',state='READY',arm='random_ready')
    b=dict(a,sample_id='astra-0001',source_digest='other')
    m=sealed(dict(schema=SCHEMA,revision=1,records=[a,b]));scope=dict(schema=SCHEMA,manifest_id=m['id'],revision=1)
    root=tmp_path/'annotation';raster=root/'render';labels=root/'gold-a';labels.mkdir(parents=True)
    receipt=render_blind(dict(manifest_id=m['id'],records=[a]),source,raster,0,1);save(raster/'receipt.json',receipt)
    e=dict(date='2025-01-01',time='15:00',direction='U',bbox=[.1,.1,.2,.2]);annotation=dict(sample_id=a['sample_id'],source_digest=sha,page_no=1,raster_sha256=receipt['records'][0]['raster_sha256'],label_status='complete_readable',events=[e],printed_midnight_markers=[],unreadable_regions=[])
    save(labels/'astra-0000.json',annotation)
    with pytest.raises(ValueError,match='confirmation_required'):g.seal_annotations(m,root,source)
    raw=g.seal_annotations(m,root,source,annotations_finished=True);validate_seal(raw)
    assert raw['missing_sample_ids']==[b['sample_id']]
    base=sealed(dict(scope,records=[dict(sample_id=a['sample_id'],status='FROZEN',stages=dict(effective=dict(events=[]))),dict(sample_id=b['sample_id'],status='HOLD_IDENTITY')]))
    final=g.adjudicate(m,base,raw);validate_seal(final);assert final['records'][0]['omission_boxes']==[e['bbox']]
    pred=sealed(dict(scope,baseline_id=base['id'],mode='PARTIAL_DIAGNOSTIC_ONLY',records=[dict(a,events=[e],signal='SUSPECT',detection_signal='SUSPECT',candidate_boxes=[e['bbox']],coordinate_frame=c.PDF_FRAME,localization_frame_verified=True,pdf_rotation=0,pdf_render_size=[100,200],inventory_exhaustive=False,regions=[]),dict(b,events=[],signal='NOT_RUN',detection_signal='NOT_RUN',inventory_exhaustive=False)]))
    result=evaluate(m,base,pred,final);assert result['acceptance']=='INCONCLUSIVE_OR_FAILED'
    assert result['overall']['counts']['correct_proposed']==1 and result['overall']['counts']['localized']==1 and result['overall']['counts']['unknown']==1
    from core.punch_coverage.benchmarks.acceptance_bridge_cli import main, validate_evaluation_frames
    validate_evaluation_frames(pred,final)
    with pytest.raises(ValueError,match='frame_unverified'):
        validate_evaluation_frames(dict(pred,records=[dict(pred['records'][0],localization_frame_verified=False)]),final)
    paths=[]
    for key,packet in (('manifest',m),('baseline',base),('predictions',pred),('gold',final)):
        path=tmp_path/f'{key}.json';save(path,packet);paths.extend(['--'+key,str(path)])
    report=tmp_path/'report.json';assert main(['evaluate',*paths,'--out',str(report)])==0
    actual=json.loads(report.read_bytes());validate_seal(actual)
    assert actual['certification']=='NOT_CERTIFIED' and actual['acceptance']=='INCONCLUSIVE_PARTIAL_DIAGNOSTIC_ONLY'
    with (raster/'astra-0000.png').open('ab') as f:f.write(b'tamper')
    with pytest.raises(ValueError,match='raster_digest_mismatch'):g.seal_annotations(m,root,source,annotations_finished=True)
