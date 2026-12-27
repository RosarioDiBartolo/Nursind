import json
from core.workspace import analysis_recovery_queue as q


def candidate(**updates):
    return {'bbox':[.1,.1,.2,.2],'word_indices':[1],'line_id':'l','text':'E19:55',
            'ocr_confidence':30,'kind':'OCR_TOKEN_RECOVERY','semantic_role':'explicit_clock',**updates}


def test_high_yield_requires_bound_day_and_nonqualifier():
    row={'date':'2024-01-02','date_bound':True,'date_evidence_word_indices':[2]}
    geom={'rotation_ccw':0}
    assert q.classify(candidate(),row,geom)==('STRONG_EXPLICIT_CLOCK_TOKEN',0)
    assert q.classify(candidate(),None,geom)==('WEAK_NO_EXACT_DAILY_ROW',None)
    assert q.classify(candidate(text='19:55p'),row,geom)==('SEMANTIC_QUALIFIER',None)
    assert q.classify(candidate(disposition={'covered':True}),row,geom)==('ALREADY_REPRESENTED',None)
    assert q.classify(candidate(word_indices=[2]),row,geom)==('DATE_ROLE_CONFIRMATION_NOT_MISSING',None)


def test_exact_prior_vs_changed_layout_or_neighbor():
    geom={'width':100,'height':100};c=candidate()
    r={'words':json.dumps([1]),'bbox':json.dumps([10,10,20,20]),'layout':'l','raw':'E19:55','receipt':'sha'}
    assert q.prior_class(c,geom,'s','l',1,[r])==('PRIOR_EXACT_REGION',['sha'])
    r['layout']='other'
    assert q.prior_class(c,geom,'s','l',1,[r])[0]=='HOLD_PRIOR_PHYSICAL_OR_LINEAGE_OVERLAP'
    r['words']=json.dumps([2]);r['bbox']=json.dumps([30,30,40,40])
    assert q.prior_class(c,geom,'s','l',1,[r])==(None,[])


def test_persistent_index_preserves_receipt_rows(tmp_path):
    path=tmp_path/'queue.sqlite';db=q.initialize(path)
    db.execute('INSERT INTO files VALUES(?,?,?,?)',('x',1,2,'sha'));db.commit();db.close()
    db=q.initialize(path)
    assert db.execute('SELECT sha FROM files').fetchone()[0]=='sha';db.close()
