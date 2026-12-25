from core.workspace.recovery_plan import plan_page,pending_after_attempt


def gap(ident,kind,reason,bbox,words=(),status='OPEN',layout='layout'):
    return dict(gap_id=ident,type=kind,reason=reason,status=status,anchor={'layout_revision':layout,'boxes':[bbox] if bbox else [],'word_indices':list(words)})


def page(gaps,source=True):
    return {'page_ref':'p','geometry':{'layout_revision':'layout'},'integration_context':{'page':{'source_digest':'sha' if source else None}},'gaps':gaps}


def test_scope_dedup_without_closing_children():
    row=gap('r','missing_daily_row','suspected_missing_daily_row',[.1,.2,.9,.3]);a=gap('a','ocr_quality','low_confidence_attendance_token',[.2,.22,.3,.25],[7]);b=gap('b','unresolved_event','ambiguous_ocr_clock_token',[.2,.22,.3,.25],[7]);outside=gap('c','ocr_quality','low_confidence_date_or_clock',[.2,.4,.3,.45],[8]);other=gap('d','unresolved_date','missing_date',[.1,.23,.15,.25],[9]);closed=gap('e','ocr_quality','low_confidence_date_or_clock',[.5,.4,.6,.45],[10],status='RESOLVED')
    plan=plan_page(page([row,a,b,outside,other,closed]));assert plan['gap_count']==5
    parent=next(t for t in plan['tasks'] if t['scope']=='row');child=next(t for t in plan['tasks'] if t['status']=='deferred')
    assert child['deferred_by']==parent['task_id'] and {g['gap_id'] for g in child['gaps']}=={'a','b'}
    assert any(t['action']=='reconcile_event' and t['status']=='queued' for t in plan['tasks'])
    empty=pending_after_attempt(plan,parent['task_id'],[]);assert empty=={'proved':[],'unproved':['a','b','r']}
    evidence={'gap_id':'a','fingerprint':next(g['fingerprint'] for g in child['gaps'] if g['gap_id']=='a'),'verified':True,'source_digest':'sha','layout_revision':'layout','evidence_ref':'verified'}
    assert pending_after_attempt(plan,parent['task_id'],[evidence])=={'proved':['a'],'unproved':['b','r']}
    assert pending_after_attempt(plan,parent['task_id'],[{**evidence,'layout_revision':'wrong'}])==empty


def test_stale_geometry_abstains_and_source_mismatch_blocks():
    g=gap('a','ocr_quality','low_confidence_attendance_token',[.2,.2,.3,.3],[7],layout='old')
    assert plan_page(page([g]))['tasks'][0]['status']=='manual'
    assert plan_page(page([g],source=False))['tasks'][0]['status']=='blocked'
