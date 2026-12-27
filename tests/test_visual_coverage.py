import numpy as np
import pytest
from core.punch_coverage.visual_coverage import coverage_edges, inspect
from core.punch_coverage.contract import Identity
from core.punch_coverage.missing_token_geometry import GlyphRun
from core.pipeline.fingerprints import fingerprint


def test_reciprocal_and_multiplicity():
    groups=[(.1,.1,.2,.2),(.3,.1,.4,.2),(.1,.4,.2,.5)]
    tokens=[(.05,.05,.6,.35),(.19,.41,.22,.49)]
    edges, owners=coverage_edges(groups,tokens)
    assert owners[0]==[0,1]
    assert edges[0][0][1]==pytest.approx(1)
    assert edges[0][0][2]<.1
    assert edges[2][0][1]<.2


def test_detector_never_treats_giant_box_as_coverage(monkeypatch):
    layout={'page_no':1,'width':100,'height':100,'rotation_ccw':0,'words':[{'text':'AB','word_index':0,'x0':2,'y0':2,'x1':90,'y1':50,'confidence':100}]}
    i=Identity('a'*64,'b'*64,fingerprint(layout),1,0,100,100)
    monkeypatch.setattr('core.punch_coverage.visual_coverage.segment',lambda *_:([GlyphRun((10,10,20,20),4,40,0,7,False),GlyphRun((30,10,40,20),4,40,0,7,False)],'glyph_runs',[]))
    report=inspect(i,layout,np.full((100,100),255,np.uint8),72)
    assert report['counts']['token_spans_multiple_visual_groups']==2
    assert report['coverage_complete_claimed'] is False
    report=inspect(i,layout,np.full((100,100),255,np.uint8),72,frame_bound=False)
    assert report['status']=='HOLD' and report['counts']['visible_group_frame_unbound']==2


def test_no_token_and_partial_overlap_never_suppressed(monkeypatch):
    layout={'page_no':1,'width':100,'height':100,'rotation_ccw':0,'words':[{'text':'A','word_index':0,'x0':19,'y0':10,'x1':25,'y1':20,'confidence':100}]}
    i=Identity('a'*64,'b'*64,fingerprint(layout),1,0,100,100)
    monkeypatch.setattr('core.punch_coverage.visual_coverage.segment',lambda *_:([GlyphRun((10,10,20,20),4,40,0,7,False),GlyphRun((30,10,40,20),4,40,0,7,False)],'glyph_runs',[]))
    report=inspect(i,layout,np.full((100,100),255,np.uint8),72)
    assert report['counts']=={'ambiguous_partial_token_overlap':1,'no_token_ink':1}
