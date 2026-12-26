import json
import sqlite3
import zlib
from collections import Counter

import pytest

from core.pipeline.fingerprints import file_digest,fingerprint
from core.tools import expected_punch_shadow as shadow
from test_expected_punch_effective_filter import fixture,SOURCE


def setup(tmp_path):
    layout,page,candidate=fixture();rev=fingerprint(layout)
    page['page_ref']='r';page['diagnostics']=dict(layout_revision=rev,source_digest=SOURCE)
    workspace=tmp_path/'workspace.sqlite'
    with sqlite3.connect(workspace) as db:
        db.execute('create table metadata(key,value)');db.execute("insert into metadata values('revision','7')")
        db.execute('create table detail_projection(lot,ref,payload)')
        db.execute('insert into detail_projection values(?,?,?)',('L','r',zlib.compress(json.dumps(dict(page=page)).encode())))
    selection=tmp_path/'selection.json';selection.write_text(json.dumps(dict(pages=[dict(lot='L',ref='r',source_digest=SOURCE,layout_revision=rev)])))
    return workspace,selection,candidate


def test_read_only_shadow_run(tmp_path,monkeypatch):
    w,s,c=setup(tmp_path);before=file_digest(w)
    monkeypatch.setattr(shadow,'detect',lambda *a,**kw:[c])
    result=shadow.run(w,s,tmp_path/'out.json',revision=7)
    assert result['publication']=='shadow' and result['candidate_dispositions']=={'EXACT_PHYSICAL_COVERED':1}
    assert file_digest(w)==before
    assert result['physical_precision'] is None
    with pytest.raises(ValueError,match='fresh_diagnostic'):shadow.run(w,s,tmp_path/'out.json',revision=7)


def test_stale_selection_and_revision_hold(tmp_path,monkeypatch):
    w,s,c=setup(tmp_path);data=json.loads(s.read_bytes());data['pages'][0]['layout_revision']='stale';s.write_text(json.dumps(data))
    monkeypatch.setattr(shadow,'detect',lambda *a,**kw:pytest.fail('must not run detector'))
    assert shadow.run(w,s,tmp_path/'out.json',revision=7)['counts']=={'HOLD_LAYOUT_CHANGED':1}
    with pytest.raises(ValueError,match='revision_changed'):shadow.run(w,s,tmp_path/'other.json',revision=8)


def test_gold_matching_counts_not_physical_recall():
    _,p,c=fixture();gold=dict(complete=True,classification='ATTENDANCE',events=[dict(date='2024-01-01',time='08:00',direction='E',bbox=None)]*2)
    result=shadow.evaluate(gold,p,[c,c]);assert result['missing_literals']==1 and result['hint_upper_bound']==1
    assert result['physical_precision'] is None and result['physical_recall'] is None
    assert shadow.evaluate(dict(gold,complete=False),p,[c])['status']=='HOLD_INCOMPLETE_GOLD'


def test_hint_requires_explicit_direction_and_matching_multiplicity():
    missing=Counter({('2024-01-01','08:00','E'):1,('2024-01-01','09:00','E'):1})
    c=dict(date='2024-01-01',possible_clock_cores=['08:00','09:00'],possible_direction='E')
    assert shadow._hint_upper_bound([c,dict(c,possible_clock_cores=['08:00'])],missing)==2
    assert shadow._hint_upper_bound([dict(c,possible_direction=None)],missing)==0


def test_malformed_detector_evidence_holds(tmp_path,monkeypatch):
    w,s,c=setup(tmp_path)
    def bad(*a,**k):raise KeyError('shape')
    monkeypatch.setattr(shadow,'detect',bad)
    assert shadow.run(w,s,tmp_path/'out.json',revision=7)['counts']=={'HOLD_MALFORMED_EVIDENCE':1}


def test_selection_rejects_bad_gold_checksum(tmp_path):
    w,s,c=setup(tmp_path)
    g=tmp_path/'gold.json';g.write_text('{}')
    with pytest.raises(ValueError,match='gold_checksum'):shadow.load_selection(s,g,'wrong')
