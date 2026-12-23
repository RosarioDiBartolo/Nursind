import cv2
import numpy as np
from core.tools.structural_segmentation import segment,METHODS
from core.tools.structural_segmentation_metrics import score,counts


def ruled():
    raster=np.full((400,500),255,np.uint8)
    for x in (50,180,320,450): cv2.line(raster,(x,40),(x,360),0,2)
    for y in (40,120,200,280,360): cv2.line(raster,(50,y),(450,y),0,2)
    return raster


def test_ruled_and_empty():
    items=segment(ruled(),METHODS[0])
    assert sum(i['kind']=='row' for i in items)==4
    assert sum(i['kind']=='column' for i in items)==3
    assert sum(i['kind']=='cell' for i in items)==12
    assert segment(ruled(),METHODS[2])==items
    for method in METHODS: assert segment(np.full((400,500),255,np.uint8),method)==[]


def test_borderless_projection():
    image=np.full((400,500),255,np.uint8)
    for y in (60,120,180,240):
        for x in (50,180,320): cv2.putText(image,'10:55',(x,y),cv2.FONT_HERSHEY_SIMPLEX,.6,0,1)
    for method in METHODS[1:]:
        items=segment(image,method)
        assert sum(i['kind']=='row' for i in items)==4
        assert sum(i['kind']=='column' for i in items)==3
        assert sum(i['kind']=='cell' for i in items)==12


def test_partial_metrics_and_duplicate_predictions():
    box=dict(kind='row',bbox=[0,0,.5,.5])
    assert counts([box,box],[box],.5)==dict(tp=1,predicted=2,gold=1)
    section=dict(verification='verified',coverage='partial',items=[box])
    result=score([box,box],section)['row']
    assert result['precision'] is None and result['f1'] is None and result['recall']==1
    section['coverage']='complete'
    assert score([box,box],section)['row']['precision']==.5
    section['verification']='candidate'
    assert score([box],section) is None
