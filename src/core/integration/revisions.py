"""Persist the evidence actually offered for review, keyed by its content revision."""
import json
import logging
from time import perf_counter
import sqlite3
import zlib
from contextlib import closing


logger = logging.getLogger(__name__)


def remember(root, pages):
    started = last_log = perf_counter()
    inserted = 0
    path = root / "integration/revisions.sqlite"
    path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("CREATE TABLE IF NOT EXISTS revisions (revision TEXT PRIMARY KEY, payload BLOB NOT NULL)")
        for index, view in enumerate(pages, 1):
            now = perf_counter()
            if index % 250 == 0 or now - last_log >= 5:
                logger.info("SQLite | revisioni %d/%d controllate, nuove=%d (%.1fs)",
                            index - 1, len(pages), inserted, now - started)
                last_log = now
            if db.execute("SELECT 1 FROM revisions WHERE revision=?", (view["revision"],)).fetchone():
                continue
            fields = ("page", "row_refs", "row_dates", "targets", "protected_events", "period")
            payload = {key: view[key] for key in fields}
            db.execute("INSERT INTO revisions VALUES (?,?)",
                       (view["revision"], zlib.compress(json.dumps(payload).encode())))
            inserted += 1
    logger.info("SQLite | revisioni controllate=%d, nuove=%d, già presenti=%d (%.1fs)",
                len(pages), inserted, len(pages) - inserted, perf_counter() - started)


def previous(root, revisions):
    path = root / "integration/revisions.sqlite"
    if not path.is_file():
        return {}
    result = {}
    with closing(sqlite3.connect(path)) as db:
        for revision in revisions:
            row = db.execute("SELECT payload FROM revisions WHERE revision=?", (revision,)).fetchone()
            if row:
                result[revision] = json.loads(zlib.decompress(row[0]))
    return result

