-- Sources are authoritative; no Effective table is persisted.
CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY, value INTEGER NOT NULL);
INSERT OR IGNORE INTO metadata VALUES ('schema', 1), ('revision', 0);
CREATE TABLE IF NOT EXISTS lots (
    id TEXT PRIMARY KEY, manifest TEXT NOT NULL, artifacts TEXT NOT NULL, projection_policy TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS documents (
    lot TEXT NOT NULL REFERENCES lots(id), id TEXT NOT NULL, payload TEXT NOT NULL,
    PRIMARY KEY(lot,id)
);
CREATE TABLE IF NOT EXISTS pages (
    lot TEXT NOT NULL, ref TEXT NOT NULL, doc TEXT NOT NULL, ordinal INTEGER NOT NULL, number INTEGER NOT NULL,
    employee TEXT, filename TEXT, payload TEXT NOT NULL, PRIMARY KEY(lot,ref),
    FOREIGN KEY(lot,doc) REFERENCES documents(lot,id), UNIQUE(lot,doc,ordinal)
);
CREATE INDEX IF NOT EXISTS pages_employee ON pages(lot,employee);
CREATE TABLE IF NOT EXISTS parsed_entities (
    lot TEXT NOT NULL, ref TEXT NOT NULL, ordinal INTEGER NOT NULL, id TEXT NOT NULL,
    kind TEXT NOT NULL, date TEXT, time TEXT, direction TEXT, payload TEXT NOT NULL,
    PRIMARY KEY(lot,id), FOREIGN KEY(lot,ref) REFERENCES pages(lot,ref)
);
CREATE INDEX IF NOT EXISTS parsed_entity_page ON parsed_entities(lot,ref,ordinal);
CREATE INDEX IF NOT EXISTS parsed_event_search ON parsed_entities(lot,kind,date,time,direction);
CREATE TABLE IF NOT EXISTS parsed_gaps (
    lot TEXT NOT NULL, ref TEXT NOT NULL, ordinal INTEGER NOT NULL, id TEXT NOT NULL,
    kind TEXT NOT NULL, status TEXT NOT NULL, payload TEXT NOT NULL,
    PRIMARY KEY(lot,id), FOREIGN KEY(lot,ref) REFERENCES pages(lot,ref)
);
CREATE INDEX IF NOT EXISTS parsed_gap_page ON parsed_gaps(lot,ref,ordinal);
CREATE INDEX IF NOT EXISTS parsed_gap_search ON parsed_gaps(lot,kind,status);
CREATE TABLE IF NOT EXISTS sources (
    id TEXT PRIMARY KEY, lot TEXT NOT NULL, ref TEXT NOT NULL, kind TEXT NOT NULL
       CHECK(kind IN ('history','ai','review')), origin TEXT NOT NULL,
    payload TEXT NOT NULL, active INTEGER NOT NULL DEFAULT 1 CHECK(active IN (0,1)),
    FOREIGN KEY(lot,ref) REFERENCES pages(lot,ref)
);
CREATE INDEX IF NOT EXISTS source_lookup ON sources(lot,ref,active,kind);
CREATE TABLE IF NOT EXISTS changes (
    revision INTEGER PRIMARY KEY, action TEXT NOT NULL, lot TEXT NOT NULL,
    source_id TEXT, detail TEXT NOT NULL, at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- Disposable production-profile read model; never used to compose a delivery.
CREATE TABLE IF NOT EXISTS page_projection (
    lot TEXT NOT NULL, ref TEXT NOT NULL, ready INTEGER NOT NULL,
    open_gaps INTEGER NOT NULL, ai_missing INTEGER NOT NULL, period_eligible INTEGER NOT NULL,
    PRIMARY KEY(lot,ref), FOREIGN KEY(lot,ref) REFERENCES pages(lot,ref)
);
CREATE INDEX IF NOT EXISTS projection_period ON page_projection(lot,period_eligible);
CREATE INDEX IF NOT EXISTS projection_gaps ON page_projection(lot,open_gaps,ai_missing);

-- Derived UI records, independently rebuildable from source tables.
CREATE TABLE IF NOT EXISTS explorer_projection (
    lot TEXT NOT NULL, ref TEXT NOT NULL, stage TEXT NOT NULL, payload TEXT NOT NULL,
    PRIMARY KEY(lot,ref,stage), FOREIGN KEY(lot,ref) REFERENCES pages(lot,ref)
);
CREATE TABLE IF NOT EXISTS profiles (
    lot TEXT NOT NULL REFERENCES lots(id), name TEXT NOT NULL, payload TEXT NOT NULL,
    PRIMARY KEY(lot,name)
);

-- Historical sources whose original page identity no longer matches Parsed.
-- They are retained for audit and never silently reattached.
CREATE TABLE IF NOT EXISTS detached_sources (
    id TEXT NOT NULL, lot TEXT NOT NULL REFERENCES lots(id), generation TEXT NOT NULL,
    reason TEXT NOT NULL, payload TEXT NOT NULL, PRIMARY KEY(id,generation)
);

-- Derived READY punch stream, updated atomically with the page list.
CREATE TABLE IF NOT EXISTS ready_projection (
    lot TEXT NOT NULL, ref TEXT NOT NULL, entity_id TEXT NOT NULL, payload TEXT NOT NULL,
    PRIMARY KEY(lot,ref,entity_id), FOREIGN KEY(lot,ref) REFERENCES pages(lot,ref)
);

-- Disposable compressed page detail, computed by the same transaction that
-- updates list and READY projections. Never an integration input.
CREATE TABLE IF NOT EXISTS detail_projection (
    lot TEXT NOT NULL, ref TEXT NOT NULL, payload BLOB NOT NULL,
    PRIMARY KEY(lot,ref), FOREIGN KEY(lot,ref) REFERENCES pages(lot,ref)
);
CREATE INDEX IF NOT EXISTS pages_document_number ON pages(lot,doc,number);

CREATE INDEX IF NOT EXISTS explorer_document_number ON explorer_projection(
    lot,stage,json_extract(payload,'$.doc'),json_extract(payload,'$.page'));


-- Disposable per-document checkpoint. Written atomically with all projections.
CREATE TABLE IF NOT EXISTS document_projection (
    lot TEXT NOT NULL, doc TEXT NOT NULL, composition_key TEXT NOT NULL,
    projection_key TEXT NOT NULL, PRIMARY KEY(lot,doc),
    FOREIGN KEY(lot,doc) REFERENCES documents(lot,id)
);
CREATE INDEX IF NOT EXISTS sources_active_lot ON sources(lot,active,ref);
