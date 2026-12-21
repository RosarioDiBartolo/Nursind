"""Read production page counts and results from a single SQL selection."""

GROUPS = {"lot": ("lot",), "document": ("lot", "doc")}
COUNTS = """count(*) AS pages, coalesce(sum(ready), 0) AS ready_events,
    coalesce(sum(open_gaps), 0) AS open_gaps, coalesce(sum(ai_missing), 0) AS ai_missing,
    coalesce(sum(period_eligible), 0) AS missing_periods"""


def query_pages(db, lots, *, employee, name, missing_period, open_only, offset, limit, group_by):
    if group_by != "none" and group_by not in GROUPS:
        raise ValueError("Invalid page grouping")
    placeholders = ",".join("?" for _ in lots)
    selection = f"""
        WITH scoped AS (
            SELECT p.lot, p.ref, p.doc, p.number, p.ordinal, p.employee, p.filename,
                   q.ready, q.open_gaps, q.ai_missing, q.period_eligible
            FROM pages p JOIN page_projection q ON p.lot=q.lot AND p.ref=q.ref
            WHERE p.lot IN ({placeholders})
        ), filtered AS (
            SELECT s.* FROM scoped s
            WHERE instr(lower(coalesce(s.employee, '')), lower(?)) > 0
              AND instr(lower(coalesce(s.filename, s.doc)), lower(?)) > 0
              AND (NOT ? OR s.period_eligible=1)
              AND (NOT ? OR EXISTS (
                  SELECT 1 FROM explorer_projection x
                  WHERE x.lot=s.lot AND x.ref=s.ref AND x.stage='effective'
                    AND json_array_length(x.payload, '$.operational_issues')>0
              ))
        )
    """
    filters = (*lots, employee, name, missing_period, open_only)
    summary = dict(db.execute(selection + "SELECT " + COUNTS + " FROM scoped", filters).fetchone())
    filtered = dict(db.execute(selection + "SELECT " + COUNTS + " FROM filtered", filters).fetchone())
    if group_by == "none":
        rows = db.execute(selection + """
            SELECT lot,ref,doc,number,employee,filename,ready,open_gaps,ai_missing,period_eligible
            FROM filtered ORDER BY employee,filename,doc,ordinal,lot,ref LIMIT ? OFFSET ?
        """, (*filters, limit, offset))
        total = filtered["pages"]
    else:
        keys = ", ".join(GROUPS[group_by])
        groups = f" FROM filtered GROUP BY {keys}"
        total = db.execute(selection + f"SELECT count(*) FROM (SELECT {keys}{groups})", filters).fetchone()[0]
        rows = db.execute(selection + f"SELECT {keys}, {COUNTS}{groups} ORDER BY {keys} LIMIT ? OFFSET ?",
                          (*filters, limit, offset))
    return dict(total=total, offset=offset, rows=[dict(row) for row in rows], summary=summary,
                filtered_summary=filtered, group_by=group_by)
