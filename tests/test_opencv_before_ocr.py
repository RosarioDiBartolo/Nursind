import cv2
import numpy as np
from core.punch_coverage.benchmarks.opencv_ocr_geometry import detect,source_box
from core.punch_coverage.benchmarks.opencv_ocr_arms import (
    merge_observations,select_uncertain,adaptive_regions,
)


def test_image_regions_include_short_date_and_clock():
    im=np.full((150,400),255,np.uint8)
    cv2.putText(im,'7',(10,45),cv2.FONT_HERSHEY_SIMPLEX,1,0,2)
    cv2.putText(im,'12:34',(150,45),cv2.FONT_HERSHEY_SIMPLEX,1,0,2)
    boxes,limits=detect(im,180)
    assert not limits
    assert any(b[0]<40 and b[2]<80 for b in boxes)
    assert any(b[0]>100 for b in boxes)
    assert source_box([0,0,20,20],100,100,90)==[.8,0,1,.2]


def test_fallback_preserves_good_words_and_replaces_tentative_only():
    good=dict(text='12:34',box=[0,0,20,20],confidence=.95)
    weak=dict(text='xx',box=[30,0,50,20],confidence=.4)
    bad_update=dict(text='12:35',box=[0,0,20,20],confidence=.99)
    better=dict(text='18:42',box=[30,0,50,20],confidence=.92)
    merged,n=merge_observations([good,weak],[bad_update,better])
    assert n==1 and good in merged and better in merged and weak not in merged
    boxes,count=select_uncertain([good,weak],100,100)
    assert count==1 and len(boxes)==1


def test_bound_adaptive_proposals():
    im=np.full((100,400),255,np.uint8)
    cv2.putText(im,'10:12',(10,45),cv2.FONT_HERSHEY_SIMPLEX,1,0,2)
    boxes,stats=adaptive_regions(im,180,[],[],budget=1)
    assert len(boxes)<=1 and stats['unexplained_regions']>=len(boxes)

def test_multiset_gold_scoring_correctly_distinguishes_lost_and_added():
    from core.punch_coverage.benchmarks.opencv_ocr_eval import compare_true
    one=dict(date='2020-01-02',time='12:34',direction='E')
    two=dict(date='2020-01-02',time='17:00',direction='U')
    bad=dict(date='2020-01-02',time='18:00',direction='U')
    gold=dict(events=[one,one,two],label_status='complete_readable')
    r=compare_true(gold,[one,one,bad],[one,two])
    assert r['correct_added']==1 and r['lost_true']==1
    assert r['additions_adjudicable']==1
    gold['label_status']='partial_unreadable'
    assert compare_true(gold,[one,one,bad],[one,two])['additions_adjudicable']==0
