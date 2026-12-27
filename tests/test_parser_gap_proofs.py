import copy
import pytest
from core.pipeline.fingerprints import fingerprint
from core.workspace.parser_gap_proofs import SCHEMA,STAMP,apply_parser_gap_packets,page_preimage,strip_packets,METHODS

def seal(x,key):
    x.pop(key,None);x[key]=fingerprint(x);return x


def fixture():
    ref='doc#p1';line='p1_l1';source='1'*64;clockbox=[.2,.2,.3,.3]
    words=[dict(word_index=0,text='03',line_id=line,x0=10,y0=20,x1=15,y1=30),
           dict(word_index=1,text='E06:55',line_id=line,x0=20,y0=20,x1=30,y1=30)]
    layout=dict(page_no=1,width=100,height=100,words=words);lr=fingerprint(layout)
    anchor=dict(layout_revision=lr,line_ids=[line],word_indices=[1],boxes=[clockbox])
    event=dict(id='event',type='event',provenance={'origin':'parser'},anchor=anchor,
               value=dict(event_ts='2020-02-03 06:55:00',event_time_hhmm='06:55',event_kind='E',source_line_id=line))
    visual=dict(verdict='VISUAL_EXACT_MISSING',operation='PROPOSE_CREATE_POSITION_ONLY',word_index=1,ref=ref,candidate_date='2020-02-03',candidate_time='06:55',candidate_direction='E')
    original=dict(visual=visual,plan_operation={})
    w=seal(dict(event_id='event',event_sha=fingerprint(event),anchor_sha=fingerprint(anchor),clock=1,day=0,line_id=line,bbox=clockbox,date='2020-02-03',time='06:55',direction='E',printed_day='03',raw_day_ocr='03',day_line_verified=True,clock_word_sha=fingerprint(words[1]),day_word_sha=fingerprint(words[0]),activation_receipt_sha256='2'*64,original_proof_sha256='3'*64,proof_kind='legacy_visual_literal',original_proof=original,original_proof_digest=fingerprint(original),activation_event=dict(new_ts='2020-02-03 06:55:00',time='06:55',direction='E',anchor_digest=fingerprint(anchor))),'witness_id')
    a=dict(gap_id='ocr',type='ocr_quality',status='OPEN',reason='uncertain_clock_signals',anchor=anchor,depends_on=[],integration_target=None,ocr_evidence=dict(line_id=line,time='06:55',direction='E',text='E06:55'))
    b=dict(gap_id='date',type='unresolved_date',status='OPEN',reason='unrecognized_daily_row',anchor=anchor,depends_on=[],integration_target='td')
    c=dict(gap_id='eventgap',type='unresolved_event',status='OPEN',reason='unrecognized_daily_row',anchor=anchor,depends_on=['date'],integration_target='te')
    unrelated=dict(gap_id='review',type='page_review',status='OPEN',reason='review_pending',anchor={},depends_on=[],integration_target=None)
    page=dict(page_ref=ref,page_record=dict(source_digest=source),geometry={'layout_revision':lr},entities=[event],quality={'functional_state':'REVIEW_REQUIRED'},gaps=[a,b,c,unrelated],integration_context=dict(page=dict(source_digest=source),spatial_context=layout,row_dates={},targets={'td':dict(kind='date',line=line,evidence={'line_id':line}),'te':dict(kind='event',line=line,evidence=dict(line_id=line,time='06:55',direction='E'))}))
    proofs=[dict(gap_id=g['gap_id'],gap_type=g['type'],gap_reason=g['reason'],old_gap_sha=fingerprint(g),exact_gap_anchor=g['anchor'],integration_target=g['integration_target'],depends_on=g['depends_on'],resolved_by=['event'],resolution_method=METHODS[g['type']]) for g in (a,b,c)]
    packet=seal(dict(schema=SCHEMA,publication='PARSER_PROOF_ONLY',admitted_revision=3509,activation_receipt_sha256='2'*64,page_ref=ref,source_digest=source,layout_revision=lr,page_preimage_sha=page_preimage(page),witnesses=[w],proofs=proofs),'packet_id')
    return page,packet


def test_exact_proof_is_replayed_without_raw_or_event_mutations():
    page,packet=fixture();result,logs=apply_parser_gap_packets(page,[packet])
    assert logs[0]['status']=='COVERED' and len(logs[0]['covered'])==3
    assert strip_packets(result)==page and result['entities']==page['entities']
    assert result['gaps'][-1]==page['gaps'][-1] and all(g.get('resolution_origin')=='parser' for g in result['gaps'][:-1])
    assert apply_parser_gap_packets(result,[packet])[0]==result


@pytest.mark.parametrize('bad',['source','layout','event','proof','anchor','missing_dependency','cycle','duplicate_occurrence','ready_guard'])
def test_invalid_or_inconsistent_packet_never_closes(bad):
    page,packet=fixture()
    if bad=='source':packet['source_digest']='9'*64
    elif bad=='layout':packet['layout_revision']='9'*64
    elif bad=='event':page['entities'][0]['value']['event_ts']='2020-02-03 07:55:00';packet['page_preimage_sha']=page_preimage(page)
    elif bad=='proof':packet['witnesses'][0]['original_proof_digest']='9'*64;seal(packet['witnesses'][0],'witness_id')
    elif bad=='anchor':packet['proofs'][0]['exact_gap_anchor']={'layout_revision':'9'*64}
    elif bad=='missing_dependency':packet['proofs']=[p for p in packet['proofs'] if p['gap_id']!='date']
    elif bad=='cycle':
        g=page['gaps'][2];g['depends_on']=['eventgap'];packet['proofs'][2].update(depends_on=['eventgap'],old_gap_sha=fingerprint(g));packet['page_preimage_sha']=page_preimage(page)
    elif bad=='duplicate_occurrence':
        g=dict(page['gaps'][2],gap_id='duplicate');page['gaps'].append(g);packet['proofs'].append(dict(packet['proofs'][2],gap_id='duplicate',old_gap_sha=fingerprint(g)));packet['page_preimage_sha']=page_preimage(page)
    elif bad=='ready_guard':page['gaps'].pop();packet['page_preimage_sha']=page_preimage(page)
    seal(packet,'packet_id');out,logs=apply_parser_gap_packets(page,[packet])
    assert logs[0]['status'].startswith('HOLD') and all(g['status']=='OPEN' for g in out['gaps'])


def test_later_event_revision_reopens_own_prior_proof_only():
    page,packet=fixture();covered,_=apply_parser_gap_packets(page,[packet]);covered['entities'][0]['value']['event_ts']='2020-02-03 07:55:00'
    out,log=apply_parser_gap_packets(covered,[packet])
    assert log[0]['status']=='HOLD_STALE_PAGE' and all(g['status']=='OPEN' for g in out['gaps'])
    assert out['entities']==covered['entities'] and out['gaps'][-1]==page['gaps'][-1]


def test_malformed_and_empty_packets_hold():
    page,packet=fixture()
    assert apply_parser_gap_packets(page,[None])[1][0]['status']=='HOLD_INVALID_PACKET'
    assert apply_parser_gap_packets(page,{'wrong':'shape'})[1][0]['status']=='HOLD_INVALID_PACKET'
    packet['proofs']=[];seal(packet,'packet_id')
    out,log=apply_parser_gap_packets(page,[packet])
    assert log[0]['status']=='HOLD_INVALID_PACKET' and strip_packets(out)==page
