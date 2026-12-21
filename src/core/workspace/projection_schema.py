"""Upgrade disposable page indexes within Workspace initialization."""


def upgrade_page_projection(db):
    legacy = db.execute(
        "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='page_projection'"
    ).fetchone()
    if legacy:
        columns = ('ready', 'open_gaps', 'ai_missing', 'period_eligible')
        for column in columns:
            db.execute(f'ALTER TABLE explorer_projection ADD COLUMN {column} INTEGER NOT NULL DEFAULT 0')
        fields = ','.join(columns)
        db.execute(f"""
            UPDATE explorer_projection AS x SET ({fields})=(
                SELECT {fields} FROM page_projection AS p WHERE p.lot=x.lot AND p.ref=x.ref
            ) WHERE x.stage='effective' AND EXISTS (
                SELECT 1 FROM page_projection AS p WHERE p.lot=x.lot AND p.ref=x.ref
            )
        """)
        db.execute('DROP TABLE page_projection')
    db.execute('CREATE INDEX IF NOT EXISTS projection_period ON explorer_projection(lot,stage,period_eligible)')
    db.execute('CREATE INDEX IF NOT EXISTS projection_gaps ON explorer_projection(lot,stage,open_gaps,ai_missing)')
    return bool(legacy)
