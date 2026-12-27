"""Read-only paginated collections over live Workspace projections."""
import json
import sqlite3
from pathlib import Path
from core.workspace.collection_facets import ai_review_filter, gap_entries, gap_values
from core.workspace.page_query import _selection, COUNTS, ORDERS
from core.workspace.strategy_projection import STRATEGIES
from core.workspace.delivery_state import STATES, describe_delivery
from core.workspace.expected_punch_gaps import attach as attach_geometry, generation as geometry_generation

SCHEMA='nursind.document_similarity_membership.v1'
UNGROUPED='@ungrouped'; STALE='@stale'


def membership_path():
    return Path(__file__).resolve().parents[3]/'benchmarks'/'document-similarity-blocco1'/'membership.sqlite'


def _attach(db,path,block):
    if path is not None and path.is_file():
        db.execute('ATTACH DATABASE ? AS clusters',(path.resolve().as_uri()+'?mode=ro',))
        metadata=dict(db.execute('SELECT key,value FROM clusters.metadata'))
        if metadata.get('schema')!=SCHEMA or metadata.get('block')!=block:
            raise ValueError('Cluster membership schema or scope mismatch')
        return metadata,'clusters.membership','clusters.groups'
    db.execute('CREATE TEMP TABLE empty_membership(lot,page_ref,layout_revision,source_digest,parser_fingerprint,group_id,similarity)')
    db.execute('CREATE TEMP TABLE empty_groups(id,label,cohesion)')
    return {},'empty_membership','empty_groups'


def identity_rechecks(db,lots,metadata,revision):
    """Immutable Parsed identity is unaffected by known source-only revisions.

    If the change journal cannot establish complete history, revalidate all
    lots. Any unrecognised action is conservatively considered an identity change.
    """
    if not metadata: return []
    base=int(metadata['workspace_revision'])
    if base==revision: return []
    if base>revision: return list(lots)
    source_only={'stage_ai','import_ai','set_period','delete_manual_source','edit_manual_source','revoke','activate','review','classify_page','profile','event','row_date'}
    try:
        changes=list(db.execute('SELECT revision,action,lot FROM changes WHERE revision>? AND revision<=? ORDER BY revision',(base,revision)))
    except sqlite3.OperationalError:return list(lots)
    if len(changes)!=revision-base or any(r[0]!=base+i+1 for i,r in enumerate(changes)):return list(lots)
    changed={r[2] for r in changes if r[1] not in source_only}
    if not all(changed):return list(lots)
    return [lot for lot in lots if lot in changed]


def category_values(q):
    """Explicit category choices are OR-ed; legacy single category is valid."""
    if q.get('page_kinds'):
        values=json.loads(q['page_kinds'])
        if not isinstance(values,list) or any(not isinstance(value,str) or not value for value in values):raise ValueError('Invalid categories')
        return list(dict.fromkeys(values))
    return [q['page_kind']] if q.get('page_kind') else []


def cluster_query(db,lots,q,revision,sidecar,block,search=None,preview=None):
    grouping=q.get('group_by') or ''
    if grouping not in ('','cluster','employee','document','category','lot','year','month'):raise ValueError('Invalid collection grouping')
    sort=q.get('sort','employee')
    if sort not in ORDERS:raise ValueError('Invalid collection ordering')
    stage=q.get('stage','effective'); source=q.get('source','all'); review=q.get('view')=='to-review' or source=='review'
    offset=max(0,int(q.get('offset',0)));limit=min(100,max(1,int(q.get('limit',40))))
    cluster_enabled=block=='Blocco 1'
    geometry_status=attach_geometry(db,revision) if stage=='effective' and not preview else 'not_applicable'
    if q.get('geometry_gap')=='1' and geometry_status!='current':raise ValueError('Geometry gap snapshot unavailable or stale')
    metadata,membership,groups=_attach(db,sidecar if cluster_enabled else None,block)
    generation='workspace:'+str(revision)+':cluster:'+metadata.get('report_identity','pending')+((':search:'+search['id']) if search else '')+((':preview:'+preview['key']) if preview else '')
    if search:
        db.execute('CREATE TEMP TABLE search_scope(lot,page_ref,PRIMARY KEY(lot,page_ref))')
        db.executemany('INSERT INTO search_scope VALUES(?,?)',search['verified']['valid'])
    if q.get('geometry_gap')=='1':generation+=':geometry:'+geometry_generation(db)
    if q.get('generation') not in (None,'',generation): raise ValueError('Cluster snapshot changed')
    db.create_function('casefold',1,str.casefold,deterministic=True)
    filter_keys={'delivery_state':'delivery_state','state':'functional_state','employee_id':'employee_id','classification':'classification','documentary_state':'state'}
    if q.get('delivery_state') and q['delivery_state'] not in STATES:raise ValueError('Invalid delivery state')
    categories=category_values(q)
    gap_types=gap_values(q.get('gap_types'))
    ai_review=ai_review_filter(q.get('ai_review'),stage)
    current=bool(metadata and int(metadata['workspace_revision'])==revision)
    rechecks=identity_rechecks(db,lots,metadata,revision)
    early_group=q.get('cluster_id') if metadata and not rechecks and q.get('cluster_id') not in (None,'',UNGROUPED,STALE) else None
    selection,args=_selection(lots,employee=q.get('employee',''),name=q.get('name',''),missing_period=q.get('missing_period')=='1',open_only=False,
                              filters={key:[q[param]] for key,param in filter_keys.items() if q.get(param)},stage=stage,preview=bool(preview),projection_only=True,cluster_group=early_group,search_scope=bool(search))
    # Use the same live projection and membership only as a label. Identity mismatch
    # is not equivalent to noise or lack of a membership record.
    identity="1" if not rechecks else """m.layout_revision=json_extract(p.payload,'$.geometry.layout_revision') AND
        m.source_digest=coalesce(nullif(json_extract(p.payload,'$.page_record.source_digest'),''),nullif(json_extract(p.payload,'$.source_digest'),''),json_extract(d.payload,'$.source_digest')) AND
        m.parser_fingerprint=json_extract(l.manifest,'$.parser.parser_fingerprint') AND coalesce(json_extract(p.payload,'$.page_record.source_mismatch'),0)=0"""
    # The source snapshot revision is the transactional identity guarantee.
    # Avoid reading massive source JSON if the exact snapshot still applies.
    identity_joins=''
    if rechecks:
        placeholders=','.join('?' for _ in rechecks)
        identity=f'(f.lot NOT IN ({placeholders}) OR ({identity}))'
        identity_joins=f'LEFT JOIN pages p ON p.lot=f.lot AND p.ref=f.ref AND f.lot IN ({placeholders}) LEFT JOIN documents d ON d.lot=p.lot AND d.id=p.doc LEFT JOIN lots l ON l.id=p.lot'
        args.extend([*rechecks,*rechecks,*rechecks])
    if not metadata: identity='0'
    sql=selection+f""", clustered AS (
        SELECT f.*, CASE WHEN m.page_ref IS NULL THEN '{UNGROUPED}' WHEN ({identity}) THEN m.group_id ELSE '{STALE}' END AS cluster_id,
        CASE WHEN ({identity}) THEN m.similarity ELSE NULL END AS similarity
        FROM filtered f {identity_joins}
        LEFT JOIN {membership} m ON m.lot=f.lot AND m.page_ref=f.ref
    )"""
    def period_dimension(part, alias=''):
        value=f"substr(json_extract(value,'$.period'),{1 if part=='year' else 6},{4 if part=='year' else 2})"
        return f"(SELECT CASE count(DISTINCT nullif({value},'')) WHEN 0 THEN '@unknown' WHEN 1 THEN min(nullif({value},'')) ELSE '@multiple' END FROM json_each({alias}payload,'$.calendar'))"

    conditions=[];more=[]
    def add(clause,*values):conditions.append(clause);more.extend(values)
    if ai_review:
        add(ai_review)
    if q.get('geometry_gap')=='1':
        geometry_kind=q.get('geometry_kind')
        if geometry_kind:
            add("""EXISTS (SELECT 1 FROM geometry_gaps.candidate_pages gg, json_each(gg.gaps) gap
                WHERE gg.lot=counted.lot AND gg.ref=counted.ref AND json_extract(gap.value,'$.reason')=?)""",geometry_kind)
        else:
            add('EXISTS (SELECT 1 FROM geometry_gaps.candidate_pages gg WHERE gg.lot=counted.lot AND gg.ref=counted.ref)')
    if q.get('group_path'):
        path=json.loads(q['group_path'])
        if not isinstance(path,list) or len(path)>7:raise ValueError('Invalid group path')
        used=set()
        for entry in path:
            if not isinstance(entry,list) or len(entry)!=2 or not all(isinstance(x,str) for x in entry):raise ValueError('Invalid group path')
            dim,key=entry
            if dim in used or dim==grouping:raise ValueError('Duplicate group dimension')
            used.add(dim)
            if dim=='document':add("json_array(lot,doc)=?",key)
            elif dim=='employee':add("coalesce(nullif(employee_id,''),'@unassigned')=?",key)
            elif dim in ('cluster','category','lot'):add({'cluster':'cluster_id=?','category':'page_kind=?','lot':'lot=?'}[dim],key)
            elif dim in ('year','month'):add(period_dimension(dim)+'=?',key)
            else:raise ValueError('Invalid group dimension')
    if q.get('cluster_id'):add('cluster_id=?',q['cluster_id'])
    if q.get('collection_lot'):add('lot=?',q['collection_lot'])
    if q.get('year') or q.get('month'):
        year=q.get('year','');month=q.get('month','')
        if year and (not year.isdigit() or not 2010<=int(year)<=9999):raise ValueError('Invalid year')
        if month and month not in tuple(f'{i:02d}' for i in range(1,13)):raise ValueError('Invalid month')
        add("EXISTS (SELECT 1 FROM json_each(payload,'$.calendar') WHERE (?='' OR substr(json_extract(value,'$.period'),1,4)=?) AND (?='' OR substr(json_extract(value,'$.period'),6,2)=?))",year,year,month,month)
    if q.get('employee_unassigned')=='1':add("coalesce(employee_id,'')=''")
    if q.get('filter_doc'):add("json_extract(payload,'$.doc')=?",q['filter_doc'].removeprefix('docs/'))
    manual=q.get('manual','all')
    if manual=='closed':add("json_extract(payload,'$.manual_reviewed')=1")
    if manual=='open':add("(coalesce(json_extract(payload,'$.manual_reviewed'),0)=0 OR coalesce(json_extract(payload,'$.manual_remaining'),0)>0 OR json_array_length(payload,'$.operational_issues')>0)")
    if review and stage=='parsed' and manual!='closed':add("state='REVIEW_REQUIRED'")
    if q.get('zero')=='1':add("coalesce(json_extract(payload,'$.events'),0)=0")
    strategy=q.get('strategy')
    if strategy:
        if strategy=='any':add("EXISTS (SELECT 1 FROM json_each(payload,'$.strategy_counts') WHERE value>0)")
        elif strategy in STRATEGIES:add("coalesce(json_extract(payload,?),0)>0",'$.strategy_counts.'+strategy)
        else:raise ValueError('Unknown strategy')
    # Issue count filters follow Explorer source semantics; review means effective
    # operational issue projection (not a new review policy).
    issue_path='$.operational_issues' if source=='review' and stage=='effective' else '$.issues'
    issue_conditions=[];issue_args=[]
    if source not in ('all','review'):issue_conditions.append("json_extract(value,'$.source')=?");issue_args.append(source)
    if q.get('kind'):issue_conditions.append("json_extract(value,'$.kind')=?");issue_args.append(q['kind'])
    count="(SELECT coalesce(sum(json_extract(value,'$.count')),0) FROM json_each(payload,?)"+(' WHERE '+' AND '.join(issue_conditions) if issue_conditions else '')+")"
    sql+=f", counted AS (SELECT clustered.*, {count} AS issue_count FROM clustered), filtered_scope AS (SELECT * FROM counted WHERE "
    args.extend([issue_path,*issue_args]);minimum=max(0,int(q.get('min',0)))
    if review and stage=='effective' and manual!='closed':minimum=max(1,minimum)
    if review and stage=='parsed' and q.get('kind'):minimum=max(1,minimum)
    if minimum:add('issue_count>=?',minimum)
    sql+=(' AND '.join(conditions) if conditions else '1')+')';args.extend(more)
    if gap_types or q.get('facets')=='1':
        sql+=f", gap_entries AS ({gap_entries('filtered_scope')})"
    sql+=', visible_all AS (SELECT * FROM filtered_scope'
    if gap_types:
        selected=','.join('?' for _ in gap_types)
        sql+=f" WHERE (lot,ref) IN (SELECT lot,ref FROM gap_entries WHERE value IN ({selected}))"
        args.extend(gap_types)
    sql+=')'
    category_clause=' WHERE page_kind IN ('+','.join('?' for _ in categories)+')' if categories else ''
    sql+=', visible AS (SELECT * FROM visible_all'+category_clause+')';args.extend(categories)
    if q.get('facets')=='1':
        facet_sql=sql+""" , facet_values AS (
            SELECT 'state' AS field,state AS value,lot,ref FROM visible
            UNION ALL SELECT 'delivery_state',delivery_state,lot,ref FROM visible
            UNION ALL SELECT 'category',page_kind,lot,ref FROM visible_all
            UNION ALL SELECT 'cluster',cluster_id,lot,ref FROM visible
            UNION ALL SELECT 'year',substr(json_extract(calendar.value,'$.period'),1,4),lot,ref FROM visible,json_each(payload,'$.calendar') calendar
            UNION ALL SELECT 'month',substr(json_extract(calendar.value,'$.period'),6,2),lot,ref FROM visible,json_each(payload,'$.calendar') calendar
            UNION ALL SELECT 'gap_type',value,lot,ref FROM gap_entries WHERE (lot,ref) IN
                (SELECT lot,ref FROM filtered_scope""" + category_clause + """)
        ) SELECT field,value,count(*) AS pages FROM (SELECT DISTINCT field,value,lot,ref FROM facet_values WHERE value IS NOT NULL AND value!='') GROUP BY field,value ORDER BY field,value"""
        facets={}
        for row in db.execute(facet_sql,[*args,*categories]):facets.setdefault(row['field'],{})[row['value']]=row['pages']
        return dict(generation=generation,workspace_revision=revision,geometry_gap_status=geometry_status,facets=facets,preview=bool(preview),category_multi=True,review_filters=True)
    # Aggregate each group once, then use SQL window totals. This keeps only
    # the requested group page in Python and avoids multiple scans of 47k rows.
    grouped_view=bool(grouping)
    fields=[piece.rsplit(' AS ',1)[1].strip() for piece in COUNTS.split(',') if ' AS ' in piece]
    # COUNTS includes commas inside coalesce; rsplit yields every alias.
    totals={key:0 for key in fields}
    result=dict(generation=generation,geometry_gap_status=geometry_status,category_multi=True,preview=bool(preview),preview_status=preview,workspace=True,workspace_revision=revision,cluster_revision=int(metadata['workspace_revision']) if metadata else None,
                cluster_status='current' if current else 'historical' if metadata else 'pending',offset=offset,kinds=[],rows=[],review_filters=True)
    if grouped_view:
        dimension={
            'cluster':('v.cluster_id',f"CASE v.cluster_id WHEN '{UNGROUPED}' THEN 'Non raggruppate' WHEN '{STALE}' THEN 'Identità obsolete' ELSE coalesce(g.label,v.cluster_id) END"),
            'employee':("coalesce(nullif(v.employee_id,''),'@unassigned')","coalesce(nullif(max(v.employee),''),'Dipendente non identificato')"),
            'document':("json_array(v.lot,v.doc)","max(v.filename)"),
            'category':('v.page_kind','v.page_kind'),
            'lot':('v.lot','v.lot'),
            'year':(period_dimension('year','v.'),period_dimension('year','v.')),
            'month':(period_dimension('month','v.'),period_dimension('month','v.')),
        }[grouping]
        key_expr,label_expr=dimension
        grouped=f' FROM visible v LEFT JOIN {groups} g ON g.id=v.cluster_id GROUP BY {key_expr}'
        if q.get('focus_group'):
            # Locate the exact sibling in the full ordered group set, not just
            # the visible 40-group batch. Navigation never loads page payloads.
            nav=sql+f""", group_nav_rows AS (SELECT {key_expr} AS key, {label_expr} AS label,count(*) AS pages {grouped}),
                ordered_groups AS (SELECT key,label,count(*) OVER() AS total,row_number() OVER group_order-1 AS position,
                    lag(json_object('key',key,'label',label)) OVER group_order AS previous,
                    lead(json_object('key',key,'label',label)) OVER group_order AS next
                    FROM group_nav_rows WINDOW group_order AS (ORDER BY pages DESC,key))"""
            found=db.execute(nav+' SELECT position,total,previous,next FROM ordered_groups WHERE key=?',(*args,q['focus_group'])).fetchone()
            navigation=dict(position=found['position'],total=found['total'],previous=json.loads(found['previous'] or 'null'),next=json.loads(found['next'] or 'null')) if found else None
            return dict(generation=generation,workspace_revision=revision,preview=bool(preview),category_multi=True,group_navigation=navigation)
        cohesion='g.cohesion' if grouping=='cluster' else 'NULL'
        aggregate=sql+f""", group_rows AS (SELECT {key_expr} AS key, {label_expr} AS label,
            {COUNTS},count(DISTINCT v.lot) AS lots,avg(v.similarity) AS mean_similarity,{cohesion} AS historical_cohesion,
            max(CASE WHEN v.similarity IS NOT NULL THEN printf('%018.15f',v.similarity)||json_object('lot',v.lot,'ref',v.ref,'doc',json_extract(v.payload,'$.doc'),'page',json_extract(v.payload,'$.page')) END) AS representative_key {grouped})"""
        windows=','.join(f'sum({key}) over() AS total_{key}' for key in fields)
        fetched=[dict(row) for row in db.execute(aggregate+f'SELECT *,count(*) over() AS group_total,{windows} FROM group_rows ORDER BY pages DESC,key LIMIT ? OFFSET ?',[*args,limit,offset])]
        if fetched:
            totals={key:fetched[0]['total_'+key] for key in fields};result['group_total']=fetched[0]['group_total']
        elif offset:
            count=db.execute(aggregate+'SELECT count(*) FROM group_rows',args).fetchone()[0]
            result['group_total']=count
            totals=dict(db.execute(sql+f'SELECT {COUNTS} FROM visible',args).fetchone())
        else:result['group_total']=0
        result['groups']=[{**{k:v for k,v in row.items() if not k.startswith('total_') and k not in ('group_total','representative_key')},'review_pages':row['functional_review_pages'],'delivery_review_pages':row['delivery_review_pages'],
                           'representative':json.loads(row['representative_key'][18:]) if row['representative_key'] else None} for row in fetched]
        # For an unfiltered query the visible pages are the full scope.
        scope_filter=any(q.get(k) for k in ('employee','name','missing_period','functional_state','delivery_state','page_kind','page_kinds','employee_id','classification','state','employee_unassigned','filter_doc','zero','strategy','kind','min','cluster_id','collection_lot','year','month','group_path','geometry_gap')) or manual!='all' or review
        result['summary']=dict(db.execute(sql+f'SELECT {COUNTS} FROM scoped',args).fetchone()) if scope_filter or gap_types or ai_review else totals
    else:
        totals=dict(db.execute(sql+f'SELECT {COUNTS} FROM visible',args).fetchone())
        result['summary']=totals
        for row in db.execute(sql+' SELECT lot,ref,payload,cluster_id,similarity,issue_count FROM visible ORDER BY '+ORDERS[sort]+' LIMIT ? OFFSET ?',[*args,limit,offset]):
            value=json.loads(row['payload']);value.update(describe_delivery(value,stage));issues=value.get('operational_issues',[]) if issue_path=='$.operational_issues' else value.get('issues',[])
            value.update(lot=row['lot'],ref=row['ref'],cluster_id=row['cluster_id'],similarity=row['similarity'],count=row['issue_count'],issues=[i for i in issues if (source in ('all','review') or i['source']==source) and (not q.get('kind') or i['kind']==q['kind'])]);result['rows'].append(value)
    if not grouped_view and geometry_status=='current':
        for row in result['rows']:
            count=db.execute('SELECT count FROM geometry_gaps.candidate_pages WHERE lot=? AND ref=?',(row['lot'],row['ref'])).fetchone()
            row['geometry_gap_count']=count[0] if count else 0
    if not grouped_view and q.get('focus_lot') and q.get('focus') and q.get('number'):
        ordered=sql+f""", ordered AS (SELECT lot,doc,number,row_number() OVER page_order-1 AS position,
           lag(json_object('lot',lot,'doc',doc,'page',number)) OVER page_order AS previous,
           lead(json_object('lot',lot,'doc',doc,'page',number)) OVER page_order AS next
           FROM visible WINDOW page_order AS (ORDER BY {ORDERS[sort]}))"""
        focus=db.execute(ordered+' SELECT position,previous,next FROM ordered WHERE lot=? AND doc=? AND number=?',
                         [*args,q['focus_lot'],q['focus'],int(q['number'])]).fetchone()
        result.update(position=focus['position'] if focus else None,previous=json.loads(focus['previous'] or 'null') if focus else None,next=json.loads(focus['next'] or 'null') if focus else None)
    result.update(total=totals['pages'],filtered_summary=totals)
    if search:result['search_scope']=dict(id=search['id'],title=search['title'],source_revision=search['source_revision'],imported=len(search['rows']),verified=len(search['verified']['valid']),stale=search['verified']['stale'],missing=search['verified']['missing'])
    if review:
        result['kinds']=[r[0] for r in db.execute(sql+" SELECT DISTINCT json_extract(value,'$.kind') FROM visible,json_each(payload,?) WHERE json_extract(value,'$.kind') IS NOT NULL ORDER BY 1",[*args,issue_path])]
    return result
