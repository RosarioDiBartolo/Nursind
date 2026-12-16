"""Read the Workspace through the existing Explorer presentation contract.

The rows are disposable incremental projections. Page detail is composed from
the source tables within the same read transaction, never from Effective.
"""
import json
from core.explorer.review import ReviewIndex, row_order
from core.explorer.priorities import annotate, decision_priority
from core.explorer.page_comparison import compare_layers
from core.semantic.inspection import page_projection
from core.semantic.diagnostics import diagnose
from core.semantic.gap_diagnostics import classify_gaps
from core.semantic.delivery_gaps import page_selection, failures
from core.semantic.issue_priorities import observation_priority, page_issue_priority
from core.workspace.composition import Profile


class WorkspaceIndex(ReviewIndex):
    def __init__(self, rows, ident):
        self.info = {'generation': ident}
        self.pages = {(r['doc'],r['page']):r for r in rows}
        self.rows = sorted(rows,key=row_order)

    def reviewed_row(self, row, reviews):
        return dict(row)

    def query(self, q, reviews=None):
        if q.get('missing_period')=='1':
            self.rows = [r for r in self.rows if r.get('period_eligible')]
        return super().query(q,reviews)


def explore(workspace, catalog, q, box):
    lot, stage = q['lot'], q.get('stage','effective')
    if stage not in ('parsed','effective'):
        raise ValueError('Invalid layer')
    with workspace.transaction() as db:
        workspace._require_projection(db,lot)
        revision=workspace._revision(db)
        ident='workspace:'+str(revision)
        if q.get('generation') not in (None, '', ident):
            raise ValueError('Workspace changed')
        root=catalog.lots[lot]
        rows=[json.loads(r[0]) for r in db.execute(
            'SELECT payload FROM explorer_projection WHERE lot=? AND stage=?',(lot,stage))]
        if stage=='effective':
            failed=failures(root)
            for row in rows:
                # Match technical extraction errors by stable file identity.
                fid=row.get('source_file_id')
                if fid in failed and row['page'] in failed[fid]['pages']:
                    row['operational_issues'].append(dict(source='review',kind='extraction_error',count=1))
        index=WorkspaceIndex(rows,ident)
        if 'page' not in q:
            return dict(index.query(q),workspace=True,workspace_revision=revision,pending_periods=0)
        row=index.pages[q['doc'],int(q['page'])]
        ref=row['ref']
        doc=workspace._doc(db,lot,ref)
        profile=Profile(ai=q.get('ai')!='0',manual=q.get('manual')!='0',
            historical_ai=q.get('historical_ai')!='0',adjacent_recovery=q.get('adjacent')!='0',
            period_recovery=q.get('period_recovery')!='0')
        composed=workspace._compose(db,lot,profile,doc=doc)
        result=workspace._page_result(db,lot,ref,composed)
        current=result['page']
        payload=catalog.cache.layout(root/'documents/docs'/row['doc'])
        layout=next((p for p in payload.get('layout',{}).get('pages',[]) if int(p['page_no'])==row['page']),{})
        info={'generation':ident,'document_hashes':{row['key']:None}}
        def reader(root,name,key,ref,info):
            return result['parsed'] if name=='parsed' else current
        semantic=page_projection(root,row['key'],ref,layout,
            {'status':'workspace','parsed':info,'effective':info},reader=reader,published_only=True)
        for name, page in [('parsed',result['parsed']),('effective',current)]:
            if name=='effective':
                diagnostic,summary=diagnose(page,result['decisions'])
                semantic[name]['diagnostics']=summary
            else:
                diagnostic=classify_gaps(page)
            annotate(semantic[name]['items'],page['integration_context']['targets'],diagnostic)
        coverage=result['coverage']
        residual={i['input_index']:dict(i,priority=observation_priority(i)) for i in coverage['unrecovered']}
        reviews={ref for s in result['sources'] if s['kind']=='review' and s['active'] and profile.manual}
        selected=page_selection(current,classify_gaps(current,reviewed=reviews),reviews,coverage)
        issues={k:v for k,v in selected['counts'].items() if k not in ('critical','ai_not_recovered')}
        issues.update({i['kind']:i['count'] for i in row.get('operational_issues') or [] if i['kind']=='extraction_error'})
        decisions=[dict(d,priority=priority,priority_reason=reason) for d in result['decisions']
                   for priority,reason in [decision_priority(d,residual.get(d.get('input_index')))]]
        semantic['effective']['event_coverage']=coverage
        return dict(row=row,generation=ident,workspace=True,workspace_revision=revision,
            preview=profile!=Profile(),sources=result['sources'],manual_period=result['period'],
            pending_periods=0,historical=False,decisions=decisions,semantic=semantic,
            comparison=compare_layers(semantic),delivery_comparison=None,
            delivery_selection=dict(gap_ids=selected['gap_ids'],unrecovered=list(residual.values()),
                page_issues=issues,page_priorities={k:page_issue_priority(k) for k in issues}),
            overlays=[dict(id=i,kind='words',label=w.get('text',''),bbox=box(w)) for i,w in enumerate(layout.get('words',[]))],
            width=layout.get('width'),height=layout.get('height'),rotation_ccw=layout.get('rotation_ccw',0),
            source_sha256=payload.get('extraction',{}).get('source_sha256'),source_link=payload.get('source',{}).get('file_link'))

def overview(workspace, lot, root):
    """Read the same incremental operational rows used for navigation."""
    from core.semantic.issue_priorities import page_issue_priority
    from collections import Counter
    with workspace.transaction() as db:
        workspace._require_projection(db,lot)
        rows=[json.loads(r[0]) for r in db.execute(
            "SELECT payload FROM explorer_projection WHERE lot=? AND stage='effective'",(lot,))]
        counts=Counter()
        recovery=set()
        page_ids={(r.get('source_file_id'),r['page']) for r in rows}
        for row in rows:
            issues=row.get('operational_issues') or []
            if issues:
                recovery.add((row.get('source_file_id'),row['page']))
            for issue in issues:
                counts[page_issue_priority(issue['kind'])]+=issue['count']
        failed=failures(root)
        missing=0
        for fid,entry in failed.items():
            if not entry['pages']:
                missing+=1
                counts[page_issue_priority('extraction_error')]+=1
            for number in set(entry['pages']):
                recovery.add((fid,number))
                counts[page_issue_priority('extraction_error')]+=1
        return dict(status='current',stage='effective',pending_periods=0,
            counts=dict(employees=len({r['employee'] for r in rows if r['employee']}),
                documents=db.execute('SELECT count(*) FROM documents WHERE lot=?',(lot,)).fetchone()[0],
                pages=len(rows),recovery_pages=len(recovery),documents_without_page=missing,
                critical_issues=counts['critical'],high_issues=counts['high']))
