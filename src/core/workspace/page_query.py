"""Read and prepare selections from the same transactional page index."""
import json

from core.integration.review_page_identity import physical_page
from core.workspace.delivery_state import sql_state, describe_delivery
from core.workspace.canonical_page_state import LEGACY_REASONS, sql_reason

GROUPS = {
    "lot": ("lot",),
    "document": ("lot", "doc"),
    "employee": ("employee_id",),
    "employee_document": ("employee_id", "lot", "doc"),
}
COUNTS = """count(*) AS pages, coalesce(sum(ready), 0) AS ready_events,
    coalesce(sum(open_gaps), 0) AS open_gaps, coalesce(sum(ai_missing), 0) AS ai_missing,
    coalesce(sum(period_eligible), 0) AS missing_periods,
    coalesce(sum(state='READY'), 0) AS ready_pages,
    coalesce(sum(state='REVIEW_REQUIRED'), 0) AS functional_review_pages,
    coalesce(sum(state='BLOCKED'), 0) AS blocked_pages,
    coalesce(sum(state='EXCLUDED'), 0) AS excluded_pages,
    coalesce(sum(state='CLOSED_WITH_LIMITATIONS'), 0) AS limited_pages,
    coalesce(sum(delivery_gap), 0) AS delivery_gap_pages,
    coalesce(sum(review_status='ok'), 0) AS reviewed_pages,
    coalesce(sum(delivery_state='READY'),0) AS delivery_ready_pages,
    coalesce(sum(delivery_state IN ('NEEDS_REVIEW','REVIEW_REQUIRED')),0) AS delivery_review_pages,
    coalesce(sum(delivery_state='BLOCKED'),0) AS delivery_blocked_pages,
    coalesce(sum(delivery_state='EXCLUDED'),0) AS delivery_excluded_pages,
    coalesce(sum(delivery_state='CLOSED_WITH_LIMITATIONS'),0) AS delivery_limited_pages,
    coalesce(sum(delivery_state='NOT_EVALUATED' OR page_state_reason='coverage_unknown'),0) AS delivery_not_evaluated_pages,
    coalesce(sum(coverage_basis='unknown'),0) AS coverage_unknown_pages,
    coalesce(sum(operational_queue_eligible),0) AS operational_queue_pages"""
ORDER = "employee, filename, doc, ordinal, lot, ref"
ORDERS = {
    'employee': ORDER,
    'document': 'doc, ordinal, lot, ref',
    'events': 'ready DESC, lot, ref',
}
FILTERS = {
    "state": "s.state",
    "delivery_state": "s.delivery_state",
    "page_state": "s.delivery_state",
    "page_state_reason": "s.page_state_reason",
    "legacy_functional_state": "s.legacy_functional_state",
    "recovery_eligible": "CAST(coalesce(s.operational_queue_eligible,1) AS TEXT)",
    "page_kind": "s.page_kind",
    "exclude_page_kind": "s.page_kind",
    "employee_id": "s.employee_id",
    "lot": "s.lot",
    "doc": "s.doc",
    "page_ref": "s.ref",
    "review_status": "s.review_status",
    "documentary_state": "json_extract(s.payload, '$.documentary_state')",
    "classification": "coalesce(json_extract(s.payload, '$.manual_classification.state'), 'AUTO')",
}
MULTIVALUED = {
    "revision_status": ("value", "$.revision_statuses"),
    "gap_reason": ("json_extract(value,'$.reason')", "$.residual_gaps"),
    "gap_priority": ("json_extract(value,'$.priority')", "$.residual_gaps"),
}


def _selection(lots, *, employee, name, missing_period, open_only, filters, stage, preview, projection_only=False, cluster_group=None, search_scope=False):
    if stage not in ("parsed", "effective"):
        raise ValueError("Invalid page layer")
    clauses = [
        "instr(casefold(coalesce(json_extract(s.payload,'$.employee'), '')), casefold(?)) > 0",
        "instr(casefold(coalesce(json_extract(s.payload,'$.name'), s.doc)), casefold(?)) > 0",
        "(NOT ? OR s.period_eligible=1)",
        "(NOT ? OR coalesce(s.operational_queue_eligible,json_array_length(s.payload,'$.operational_issues')>0))",
    ]
    args = [stage, *lots, employee, name, missing_period, open_only]
    for key, values in (filters or {}).items():
        if key not in FILTERS | MULTIVALUED or not isinstance(values, (tuple, list)) or not values:
            raise ValueError("Invalid page filter")
        for value in values:
            if not isinstance(value, str):
                raise ValueError("Invalid page filter value")
        if key in ("state", "delivery_state", "page_state"):
            choices = []
            for value in values:
                choices.append(f"{FILTERS[key]}=?")
                args.append(value)
                if value in LEGACY_REASONS:
                    choices.append("(s.state='REVIEW_REQUIRED' AND s.page_state_reason=?)")
                    args.append(LEGACY_REASONS[value])
                elif value == "REVIEW_REQUIRED" and key in ("delivery_state", "page_state"):
                    choices.append("s.delivery_state IN ('NEEDS_REVIEW','NOT_EVALUATED')")
            clauses.append("(" + " OR ".join(choices) + ")")
            continue
        placeholders = ",".join("?" for _ in values)
        if key in MULTIVALUED:
            item, path = MULTIVALUED[key]
            clauses.append(f"EXISTS (SELECT 1 FROM json_each(s.payload, '{path}') WHERE {item} IN ({placeholders}))")
        else:
            operator = "NOT IN" if key == "exclude_page_kind" else "IN"
            clauses.append(f"{FILTERS[key]} {operator} ({placeholders})")
        args.extend(values)
    placeholders = ",".join("?" for _ in lots)
    projection = 'preview_projection' if preview else 'explorer_projection'
    identity_fields = ("q.lot,q.ref,json_extract(q.payload,'$.doc') AS doc, json_extract(q.payload,'$.page') AS number, json_extract(q.payload,'$.page') AS ordinal, json_extract(q.payload,'$.employee') AS employee, json_extract(q.payload,'$.name') AS filename" if projection_only else 'p.lot,p.ref,p.doc,p.number,p.ordinal,p.employee,p.filename')
    joined = f'{projection} q' if projection_only else f'pages p JOIN {projection} q ON p.lot=q.lot AND p.ref=q.ref'
    lot_field = 'q.lot' if projection_only else 'p.lot'
    if cluster_group is not None:
        if not projection_only: raise ValueError('Cluster group requires projection scope')
        joined = 'clusters.membership cm JOIN '+joined+' ON cm.lot=q.lot AND cm.page_ref=q.ref AND cm.group_id=?'
        args.insert(0,cluster_group)
    if search_scope:
        if not projection_only: raise ValueError('Search scope requires projection')
        joined += ' JOIN temp.search_scope ss ON ss.lot=q.lot AND ss.page_ref=q.ref'
    return f"""
        WITH scoped AS (
            SELECT {identity_fields},
                   q.ready, q.open_gaps, q.ai_missing, q.period_eligible, q.payload,
                   json_extract(q.payload,'$.employee_id') AS employee_id,
                   coalesce(json_extract(q.payload,'$.page_state'),json_extract(q.payload,'$.state')) AS state,
                   coalesce(json_extract(q.payload,'$.legacy_functional_state'),json_extract(q.payload,'$.state')) AS legacy_functional_state,
                   {sql_reason()} AS page_state_reason,
                   json_extract(q.payload,'$.coverage_basis') AS coverage_basis,
                   json_extract(q.payload,'$.operational_queue_eligible') AS operational_queue_eligible,
                   coalesce(json_extract(q.payload,'$.page_kind'),'unknown') AS page_kind,
                   json_extract(q.payload,'$.review_status') AS review_status,
                   coalesce(json_extract(q.payload,'$.delivery_gap'),0) AS delivery_gap,
                   {sql_state()} AS delivery_state
            FROM {joined}
            WHERE q.stage=? AND {lot_field} IN ({placeholders})
        ), filtered AS (SELECT s.* FROM scoped s WHERE {" AND ".join(clauses)})
    """, args


def query_pages(db, lots, *, offset, limit, group_by, stage, filters, employee, name,
                missing_period, open_only, prepare=False, group=None, focus=None, sort='employee', preview=False):
    if group_by != "none" and group_by not in GROUPS:
        raise ValueError("Invalid page grouping")
    if sort not in ORDERS or (focus is not None and (
        group_by != 'none' or not isinstance(focus, (tuple, list)) or len(focus) != 2
        or not all(isinstance(part, str) for part in focus)
    )):
        raise ValueError("Invalid page order or navigation")
    order = ORDERS[sort]
    db.create_function('casefold', 1, str.casefold, deterministic=True)
    selection, args = _selection(lots, employee=employee, name=name, missing_period=missing_period,
                                 open_only=open_only, filters=filters, stage=stage, preview=preview)
    if prepare:
        where = ""
        if group is not None:
            keys = GROUPS.get(group_by, ())
            if not keys or group.keys() != set(keys):
                raise ValueError("Invalid selection group")
            where = " WHERE " + " AND ".join(f"{key} IS ?" for key in keys)
            args.extend(group[key] for key in keys)
        assignments = [dict(row) for row in db.execute(selection + """
            SELECT lot,ref AS page_ref,doc,number AS original_page,
                   json_extract(payload,'$.source_sha256') AS source_digest,
                   (SELECT json_extract(p.payload,'$.integration_context.revision')
                    FROM pages p WHERE p.lot=filtered.lot AND p.ref=filtered.ref) AS page_revision
            FROM filtered""" + where + f" ORDER BY {order}", args)]
        verified = [r for r in assignments if r['source_digest'] and r['original_page'] > 0]
        physical = {physical_page(r) for r in verified}
        return dict(assignments=assignments, logical_pages=len(assignments), physical_pages=len(physical),
                    unverified_pages=len(assignments)-len(verified))

    summary = dict(db.execute(selection + f"SELECT {COUNTS} FROM scoped", args).fetchone())
    filtered = dict(db.execute(selection + f"SELECT {COUNTS} FROM filtered", args).fetchone())
    navigation = None
    if group_by == "none":
        if focus is not None:
            navigation = _navigate(db, selection, args, order, focus)
        rows = [dict(dict(row), detail=json.loads(row["payload"])) for row in db.execute(
            selection + f"SELECT * FROM filtered ORDER BY {order} LIMIT ? OFFSET ?", (*args, limit, offset))]
        for row in rows:
            del row["payload"]
            row["detail"].update(describe_delivery(row["detail"],stage))
        total = filtered["pages"]
    else:
        keys = ", ".join(GROUPS[group_by])
        groups = f" FROM filtered GROUP BY {keys}"
        total = db.execute(selection + f"SELECT count(*) FROM (SELECT {keys}{groups})", args).fetchone()[0]
        rows = [dict(row) for row in db.execute(
            selection + f"SELECT {keys}, {COUNTS}{groups} ORDER BY {keys} LIMIT ? OFFSET ?",
            (*args, limit, offset))]
    return dict(total=total, offset=offset, rows=rows, summary=summary, filtered_summary=filtered,
                group_by=group_by, navigation=navigation)


def explorer_rows(db, lot, *, stage, preview, employee='', name='', missing_period=False, filters=None):
    """Apply the shared index predicates before the historical Explorer issue filters."""
    db.create_function('casefold', 1, str.casefold, deterministic=True)
    sql, args = _selection((lot,), employee=employee, name=name, missing_period=missing_period,
                           open_only=False, filters=filters, stage=stage, preview=preview)
    return [json.loads(row[0]) for row in db.execute(sql + 'SELECT payload FROM filtered', args)]


def _navigate(db, selection, args, order, focus):
    row = db.execute(selection + f""", ordered AS (
        SELECT lot, ref, row_number() OVER page_order - 1 AS position,
               lag(json_array(lot,ref)) OVER page_order AS prev,
               lead(json_array(lot,ref)) OVER page_order AS next
        FROM filtered WINDOW page_order AS (ORDER BY {order})
    ) SELECT position, prev, next FROM ordered WHERE lot=? AND ref=?
    """, (*args, *focus)).fetchone()
    if row is None:
        return None
    return dict(position=row['position'], previous=json.loads(row['prev'] or 'null'),
                next=json.loads(row['next'] or 'null'))
