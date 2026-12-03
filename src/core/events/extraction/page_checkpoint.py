"""Durable per-page outputs and layout preferences within the event stage."""

import hashlib
import json
import sqlite3
from functools import lru_cache
from pathlib import Path

from .layout_clusters import fingerprint, nearest


@lru_cache(maxsize=1)
def engine_version():
    root = Path(__file__).parent
    digest = hashlib.sha256()
    for path in sorted([*root.rglob("*.py"), root.parents[1] / "parsing.py"]):
        digest.update(path.name.encode())
        digest.update(path.read_bytes())
    return digest.hexdigest()


class PageCheckpoint:
    def __init__(self, path):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(path, timeout=30)
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS pages(ref TEXT PRIMARY KEY, digest TEXT, data TEXT);
            CREATE TABLE IF NOT EXISTS clusters(id INTEGER PRIMARY KEY, prototype TEXT);
            CREATE TABLE IF NOT EXISTS votes(ref TEXT PRIMARY KEY, version TEXT, cluster INTEGER, strategy TEXT);
        """)

    def key(self, layout, context):
        encoded = json.dumps(
            [engine_version(), layout, context], sort_keys=True, separators=(",", ":")
        )
        return hashlib.sha256(encoded.encode()).hexdigest()

    def load(self, ref, digest):
        row = self.db.execute(
            "SELECT data FROM pages WHERE ref=? AND digest=?", (ref, digest)
        ).fetchone()
        return json.loads(row[0]) if row else None

    def _cluster(self, vector):
        return nearest(
            vector,
            ((i, json.loads(p)) for i, p in self.db.execute("SELECT id, prototype FROM clusters")),
        )

    def preferred(self, layout, text):
        cluster = self._cluster(fingerprint(layout, text))
        row = self.db.execute(
            """SELECT strategy FROM votes WHERE cluster=? AND version=?
            GROUP BY strategy ORDER BY count(*) DESC,strategy LIMIT 1""",
            (cluster, engine_version()),
        ).fetchone()
        return row[0] if row else None

    def save(self, ref, digest, outcome, layout, text):
        with self.db:
            self.db.execute(
                "INSERT OR REPLACE INTO pages VALUES(?,?,?)", (ref, digest, json.dumps(outcome))
            )
            self.db.execute("DELETE FROM votes WHERE ref=?", (ref,))
            page = outcome[0]
            vector = fingerprint(layout, text)
            cluster = self._cluster(vector)
            if cluster is None:
                cluster = self.db.execute(
                    "INSERT INTO clusters(prototype) VALUES(?)", (json.dumps(vector),)
                ).lastrowid
            if (
                page["page_status"] == "parsed_complete"
                and page["strategy_validated"]
            ):
                self.db.execute(
                    "INSERT INTO votes VALUES(?,?,?,?)",
                    (ref, engine_version(), cluster, page["parser_id"]),
                )

    def close(self):
        self.db.close()
