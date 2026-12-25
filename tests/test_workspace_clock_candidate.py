import pytest
from core.events.extraction.stream_outputs import EventOutputWriter
from core.semantic import convert
from core.semantic.parsing import publish_parsed
from test_semantic_pipeline import publish,REF
from test_workspace import workspace


def test_low_confidence_confirmation_and_explicit_candidate_materialization(tmp_path,monkeypatch):
    append=EventOutputWriter.append
    def modified(self,events,pages):
        for p in pages:
            evidence=p['_evidence'];evidence['punches']=[]
            evidence['uncertain']=[dict(kind='ambiguous_clock_token',reason='ambiguous_ocr_clock_token',line_id='l1',line_no=1,
                status='unresolved',text='|Ul400',word_index=2,page_word_index=30,word_indices=[30],bbox=[50,20,70,25],possible_readings=[{'time':'14:00','direction':'U'}])]
        return append(self,events,pages)
    monkeypatch.setattr(EventOutputWriter,'append',modified)
    monkeypatch.setattr(convert,'ocr_issues',lambda *_:[{'reason':'low_confidence_attendance_token','word_indices':[30],'line_id':'l1','text':'|Ul400','confidence':46}])
    root=tmp_path/'lot';publish(root);publish_parsed(root);ws=workspace(tmp_path);ws.import_lot('lot',root)
    before=ws.page('lot',REF);ready=before['ready'];ocr=next(g for g in before['page']['gaps'] if g['reason']=='low_confidence_attendance_token');ambiguous=next(g for g in before['page']['gaps'] if g['reason']=='ambiguous_ocr_clock_token');row=ambiguous['parent_id']
    confirmed=ws.confirm_gap('lot',REF,ocr['gap_id'],'Text checked',expected=before['revision'])
    assert confirmed['ready']==ready
    assert next(g['status'] for g in confirmed['page']['gaps'] if g['gap_id']==ocr['gap_id'])=='MANUAL_CLOSED'
    assert next(g['status'] for g in confirmed['page']['gaps'] if g['gap_id']==ambiguous['gap_id'])=='OPEN'
    with pytest.raises(ValueError):
        ws.edit_event('lot',REF,'CREATE',{'date':'2020-11-13','time':'14:00','direction':'U','row_id':row},reason='Verified reading',gap_id=ambiguous['gap_id'],expected=confirmed['revision'])
    after=ws.edit_event('lot',REF,'CREATE',{'date':'2020-11-12','time':'14:00','direction':'U','row_id':row},reason='Verified reading',gap_id=ambiguous['gap_id'],expected=confirmed['revision'])
    assert after['ready']==ready+1 and after['parsed']==before['parsed']
    assert next(g['status'] for g in after['page']['gaps'] if g['gap_id']==ambiguous['gap_id'])=='RESOLVED'
    e=next(e for e in after['page']['entities'] if e['type']=='event' and e['value']['event_time_hhmm']=='14:00')
    assert e['anchor']['word_indices']==[30] and e['parent_id']==row
    source=next(s for s in after['sources'] if s['payload'].get('clock_candidate_resolution'))
    revoked=ws.delete_manual_sources('lot',REF,source['id'],expected=after['revision']);assert revoked['ready']==ready
    assert next(g['status'] for g in revoked['page']['gaps'] if g['gap_id']==ambiguous['gap_id'])=='OPEN'
