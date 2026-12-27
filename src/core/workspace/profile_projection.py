"""Build a read-only profile preview in connection-local SQLite storage."""
from core.pipeline.progress import compact_progress, progress_operation
from core.workspace.composition import Profile, compose, enabled_sources
from core.workspace.projection import project_document
from core.workspace.canonical_projection_materializer import document_state_rows
from core.workspace.page_state_storage import archive_history, enabled, source_history


def projection_for(workspace, db, lots, stage, profile):
    if stage != 'effective' or profile == Profile():
        return 'explorer_projection'

    db.execute("""CREATE TEMP TABLE preview_projection AS
        SELECT * FROM explorer_projection WHERE 0""")
    db.execute('CREATE UNIQUE INDEX temp.preview_page ON preview_projection(lot,ref,stage)')
    plans = []
    for lot in lots:
        rows = db.execute('SELECT id FROM documents WHERE lot=? ORDER BY id', (lot,))
        plans.extend((lot, row[0]) for row in rows)
    with progress_operation('Workspace | preview profile', total=len(plans)) as progress:
        pages = 0
        for lot, key in plans:
            projected = project_preview_document(workspace,db,lot,key,profile)
            db.executemany('INSERT INTO preview_projection VALUES (?,?,?,?,?,?,?,?)', projected['rows'])
            pages += len(projected['rows'])
            progress.advance()
        progress.finish(details=f'lotti={len(lots)} | documenti={len(plans)} | pagine={pages} | output=SQLite TEMP')
    return 'preview_projection'


def project_preview_document(workspace,db,lot,key,profile,sources=None):
    originals, parsed = workspace._baseline(db, lot, key)
    sources = list(enabled_sources(workspace._sources(db, lot, key), profile)) if sources is None else sources
    with compact_progress():
        result = compose(originals, parsed, sources, profile, build_report=False)
    return project_preview_rows(workspace, db, lot, key, originals[0],
                                result['documents'][0], result['decisions'], sources)


def project_preview_rows(workspace, db, lot, key, original, effective, decisions, sources):
    projected = project_document(lot, original, effective, decisions, sources,
                                 include_parsed=False, rows_only=True)
    if enabled(db):
        return document_state_rows(projected, workspace._sources(db, lot, key), None,
                                   workspace._revision(db), history_records=source_history(db, lot, key),
                                   archived_history=archive_history(db, lot, key))
    return projected
