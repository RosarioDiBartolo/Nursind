"""Read the Workspace through the existing Explorer presentation contract.

Rows and production page details are disposable incremental projections.
Experimental profiles compose on demand; no legacy Effective is read.
"""
import json
from core.explorer.review import ReviewIndex, row_order
from core.explorer.priorities import annotate, decision_priority
from core.explorer.page_comparison import compare_layers
from core.semantic.inspection import page_projection
from core.semantic.diagnostics import diagnose
from core.semantic.gap_diagnostics import classify_gaps
from core.semantic.delivery_gaps import failures
from core.semantic.issue_priorities import observation_priority, page_issue_priority
from core.workspace.composition import Profile, enabled_sources
from core.workspace.profile_projection import projection_for, project_preview_rows
from core.workspace.page_query import explorer_rows
from core.workspace.page_state_evidence import inspector_selection
from core.workspace.profile_settings import profile_from_query
from core.workspace.delivery_state import describe_delivery
from core.workspace.strategy_projection import event_strategies, strategy_counts, matches_strategy
from core.semantic.page_classification import classification, closed_classification
from core.tools.inspector_pdf import SourcePDFError
from core.workspace.semantic_geometry import view_layout
from core.workspace.expected_punch_gaps import attach as attach_geometry, page_gaps, items as geometry_items


class WorkspaceIndex(ReviewIndex):
    def __init__(self, rows, ident):
        self.info = {'generation': ident}
        self.pages = {(r['doc'],r['page']):r for r in rows}
        self.rows = sorted(rows,key=row_order)

    def reviewed_row(self, row, reviews):
        return dict(row)

    def query(self, q, reviews=None):
        if q.get('strategy'):
            self.rows = [r for r in self.rows if matches_strategy(r,q['strategy'])]
        return super().query(q,reviews)


def source_document(workspace, catalog, lot, name):
    """Resolve an imported document independently of pending legacy publication."""
    if not name or '/' in name or '\\' in name or not name.endswith('.json'):
        raise KeyError('Unknown document')
    with workspace.transaction() as db:
        present = db.execute("""SELECT json_extract(p.payload,'$.page_record.source_digest'),
            json_extract(p.payload,'$.page_record.source_mismatch')
            FROM explorer_projection e JOIN pages p ON p.lot=e.lot AND p.ref=e.ref
            WHERE e.lot=? AND e.stage='parsed' AND json_extract(e.payload,'$.doc')=? LIMIT 1""",
            (lot, name)).fetchone()
    if not present:
        raise KeyError('Unknown document')
    payload = catalog.cache.layout(catalog.lots[lot] / 'documents/docs' / name)
    expected, mismatch = present
    if mismatch or (expected and payload.get('extraction', {}).get('source_sha256') != expected):
        raise SourcePDFError('source_pdf_hash_mismatch', 409)
    return payload


def explore(workspace, catalog, q, box):
    lot, stage = q['lot'], q.get('stage','effective')
    profile = profile_from_query(q)
    if stage not in ('parsed','effective'):
        raise ValueError('Invalid layer')
    with workspace.transaction() as db:
        workspace._require_projection(db,lot)
        revision=workspace._revision(db)
        ident='workspace:'+str(revision)
        if q.get('generation') not in (None, '', ident):
            raise ValueError('Workspace changed')
        root=catalog.lots[lot]
        failed = failures(root) if stage=='effective' else {}
        if 'page' not in q:
            table = projection_for(workspace, db, (lot,), stage, profile)
            filter_keys = {'delivery_state':'delivery_state','legacy_functional_state':'functional_state',
                           'page_state_reason':'page_state_reason', 'page_kind':'page_kind',
                           'employee_id':'employee_id', 'classification':'classification'}
            rows = explorer_rows(db, lot, stage=stage, preview=table=='preview_projection',
                                 employee=q.get('employee', ''), name=q.get('name', ''),
                                 missing_period=q.get('missing_period')=='1',
                                 filters={key:[q[param]] for key,param in filter_keys.items() if q.get(param)})
            geometry_status='not_applicable'
            if stage=='effective' and profile==Profile():
                geometry_status=attach_geometry(db,revision)
                if q.get('geometry_gap')=='1':
                    if geometry_status!='current':raise ValueError('Geometry gap snapshot unavailable or stale')
                    refs={r[0] for r in db.execute('SELECT ref FROM geometry_gaps.candidate_pages WHERE lot=?',(lot,))}
                    rows=[r for r in rows if r['ref'] in refs]
            elif q.get('geometry_gap')=='1':raise ValueError('Geometry gaps require current Effective')
            for row in rows:
                _annotate_failure(row, failed)
                row.update(describe_delivery(row,stage))
            index=WorkspaceIndex(rows,ident)
            rest = {k:v for k,v in q.items() if k not in ('employee', 'name', 'employee_id')}
            return dict(index.query(rest),workspace=True,workspace_revision=revision,pending_periods=0,
                        preview=stage=='effective' and profile!=Profile(),geometry_gap_status=geometry_status)
        rows = [json.loads(r[0]) for r in db.execute("""SELECT payload FROM explorer_projection
                WHERE lot=? AND stage=? AND json_extract(payload,'$.doc')=?
                  AND json_extract(payload,'$.page')=?""", (lot,stage,q['doc'],int(q['page'])))]
        if len(rows)!=1:
            raise KeyError('Unknown or ambiguous page')
        row=rows[0]
        ref=row['ref']
        result=workspace._read_page(db,lot,ref,profile)
        current=result['page']
        sources = list(enabled_sources(result['sources'], profile))
        if stage=='effective' and profile!=Profile():
            document = dict(document_id=row['key'], pages=[current])
            projected = project_preview_rows(workspace, db, lot, row['key'], document, document,
                                             result['decisions'], sources)
            row = json.loads(projected['rows'][0][3])
        _annotate_failure(row, failed)
        row.update(describe_delivery(row,stage))
        payload=catalog.cache.layout(root/'documents/docs'/row['doc'])
        from core.workspace.semantic_geometry import raw_page_layout
        from core.events.extraction.page_relevance import native_layout
        from core.pipeline.fingerprints import fingerprint as layout_digest
        raw = raw_page_layout(payload, row['page'])
        meta = next((p for p in payload.get('extraction', {}).get('pages', [])
                     if str(p.get('page_no')) == str(row['page'])), {})
        extraction = 'native' if native_layout(meta) else 'published' if meta.get('method') == 'ocr' else 'unknown'
        layout,semantic_layout,layout_status=view_layout(
            payload,result['parsed'],current,ref,row['page'],q.get('layout_source','semantic'),
            workspace_path=workspace.path)
        info={'generation':ident,'document_hashes':{row['key']:None}}
        def reader(root,name,key,ref,info):
            return result['parsed'] if name=='parsed' else current
        semantic=page_projection(root,row['key'],ref,semantic_layout,
            {'status':'workspace','parsed':info,'effective':info},reader=reader,published_only=True)
        for name, page in [('parsed',result['parsed']),('effective',current)]:
            if name=='effective':
                diagnostic,summary=diagnose(page,result['decisions'])
                semantic[name]['diagnostics']=summary
            else:
                diagnostic=classify_gaps(page)
            annotate(semantic[name]['items'],page['integration_context']['targets'],diagnostic)
            if name=='effective':
                for item in semantic[name]['items']:
                    if item['kind']=='semantic_event':
                        item['strategies']=event_strategies(item['detail'])
        geometry_status,geometry_gaps='not_applicable',[]
        if stage=='effective' and profile==Profile():
            geometry_status,geometry_gaps=page_gaps(db,lot,current,revision)
            semantic['effective']['items'].extend(geometry_items(geometry_gaps,semantic_layout,semantic['effective']['layout_matches']))
        semantic['effective']['geometry_gaps']=geometry_gaps
        coverage=result['coverage']
        selected = inspector_selection(row, coverage) if 'page_state_policy' in row else dict(
            gap_ids=[], unrecovered=[], counts={})
        residual={i['input_index']:dict(i,priority=observation_priority(i)) for i in selected['unrecovered']}
        issues={k:v for k,v in selected['counts'].items() if k not in ('critical','ai_not_recovered')}
        issues.update({i['kind']:i['count'] for i in row.get('operational_issues') or [] if i['kind']=='extraction_error'})
        decisions=[dict(d,priority=priority,priority_reason=reason,manual_dismissed=closed_classification(current) and d.get('input_index') in {i['input_index'] for i in (classification(current) or {}).get('dismissed_ai',[])}) for d in result['decisions']
                   for priority,reason in [decision_priority(d,residual.get(d.get('input_index')))]]
        if closed_classification(current):
            decisions=[dict(d,priority=None,priority_reason=None) for d in decisions]
        semantic['effective']['event_coverage']=coverage
        semantic['effective']['strategy_counts']=strategy_counts(current)
        can_recover = (profile==Profile() and stage=='effective'
                       and row.get('operational_queue_eligible') is True)
        return dict(row=row,generation=ident,workspace=True,workspace_revision=revision,
            extraction_source=extraction, extraction_layout=layout_digest(raw) if raw else None,
            geometry_gap_status=geometry_status,geometry_gap_count=len(geometry_gaps),preview=profile!=Profile(),page_reprocess_supported=can_recover,page_reprocess_review_supported=can_recover,sources=result['sources'],manual_period=result['period'],
            manual_classification=classification(current),
            pending_periods=0,historical=False,decisions=decisions,semantic=semantic,
            comparison=compare_layers(semantic),delivery_comparison=None,
            delivery_selection=dict(gap_ids=selected['gap_ids'],unrecovered=list(residual.values()),
                page_issues=issues,page_priorities={k:page_issue_priority(k) for k in issues}),
            overlays=[dict(id=f"{layout_status['layout_revision']}:{i}",kind='words',layout_revision=layout_status['layout_revision'],label=w.get('text',''),bbox=box(w),
                           word_index=w.get('word_index',i),confidence=w.get('confidence'))
                      for i,w in enumerate(layout.get('words',[]))],
            width=layout.get('width'),height=layout.get('height'),rotation_ccw=layout.get('rotation_ccw'),
            **layout_status,
            source_sha256=payload.get('extraction',{}).get('source_sha256'),source_link=payload.get('source',{}).get('file_link'))


def _annotate_failure(row, failed):
    if 'page_state_policy' in row:
        return
    fid = row.get('source_file_id')
    if fid in failed and row['page'] in failed[fid]['pages']:
        row['operational_issues'].append(dict(source='review',kind='extraction_error',count=1))

def overview(workspace, lot, root, *, db=None):
    """Aggregate only SQLite list projections, plus technical extraction errors."""
    if db is None:
        with workspace.transaction() as connection:
            return overview(workspace,lot,root,db=connection)
    from collections import Counter
    workspace._require_projection(db,lot)
    counts=Counter()
    for kind,n in db.execute("""
        SELECT j.key,sum(j.value)
        FROM explorer_projection p, json_each(p.payload,'$.delivery_counts') j
        WHERE p.lot=? AND p.stage='effective' GROUP BY j.key
    """,(lot,)):
        counts[page_issue_priority(kind)]+=n
    recovery=set(tuple(row) for row in db.execute("""
        SELECT json_extract(payload,'$.source_file_id'),json_extract(payload,'$.page')
        FROM explorer_projection WHERE lot=? AND stage='effective'
            AND json_extract(payload,'$.operational_queue_eligible')=1
    """,(lot,)))
    employees,pages=db.execute("""SELECT count(DISTINCT nullif(employee,'')),count(*)
        FROM pages WHERE lot=?""",(lot,)).fetchone()
    failed=failures(root)
    missing=0
    for fid,entry in failed.items():
        if not entry['pages']:
            missing+=1
            counts[page_issue_priority('extraction_error')]+=1
        for number in set(entry['pages']):
            counts[page_issue_priority('extraction_error')]+=1
    return dict(status='current',stage='effective',pending_periods=0,
        counts=dict(employees=employees,
            documents=db.execute('SELECT count(*) FROM documents WHERE lot=?',(lot,)).fetchone()[0],
            pages=pages,recovery_pages=len(recovery),documents_without_page=missing,
            critical_issues=counts['critical'],high_issues=counts['high']))
