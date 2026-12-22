"""Single-document reads must scale with that document, not the lot."""
from core.workspace.store import Workspace


def test_document_reads_are_bounded_by_indexed_pages(tmp_path):
    ws = Workspace(tmp_path / 'workspace.sqlite')
    ws.initialize()
    lot, doc, ref = 'block/lot', 'target', 'target-page'
    parsed = {'document_hashes': {doc: 'digest'}}
    with ws.transaction(write=True) as db:
        db.execute("INSERT INTO lots VALUES(?, '{}', '', 'pending')", (lot,))
        for key, page in [(doc, ref), ('other', 'other-page')]:
            db.execute("INSERT INTO documents VALUES(?, ?, '{}')", (lot, key))
            db.execute("INSERT INTO pages VALUES(?,?,?,0,1,NULL,NULL,'{}')", (lot, page, key))

        def add_rows(page, n):
            db.executemany(
                "INSERT INTO parsed_entities VALUES(?,?,?,?,'event',NULL,NULL,NULL,?)",
                [(lot, page, i, f'{page}-event-{i}', f'{{"index":{i}}}') for i in range(n)],
            )
            db.executemany(
                "INSERT INTO parsed_gaps VALUES(?,?,?,?,'ocr_quality','OPEN',?)",
                [(lot, page, i, f'{page}-gap-{i}', f'{{"index":{i}}}') for i in range(n)],
            )
            db.executemany(
                "INSERT INTO sources VALUES(?,?,?,'ai','test','{}',1)",
                [(f'{page}-source-{i}', lot, page) for i in range(n)],
            )

        def read_document():
            ticks = 0

            def count():
                nonlocal ticks
                ticks += 1
                return 0

            db.set_progress_handler(count, 100)
            try:
                result = ws._baseline(db, lot, doc, parsed=parsed), ws._sources(db, lot, doc)
            finally:
                db.set_progress_handler(None, 0)
            return result, ticks

        add_rows(ref, 3)
        expected, small = read_document()
        add_rows('other-page', 5000)
        actual, large = read_document()

        assert actual == expected
        # A document-scoped read must not scan thousands of unrelated rows.
        # Count SQLite VM instructions, avoiding machine-dependent timing thresholds.
        assert large <= small + 10, (small, large)
        assert [e['index'] for e in actual[0][0][0]['pages'][0]['entities']] == [0, 1, 2]
        assert [g['index'] for g in actual[0][0][0]['pages'][0]['gaps']] == [0, 1, 2]
        assert len(actual[1]) == 3

