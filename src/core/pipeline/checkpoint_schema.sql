-- Additive Workspace checkpoint ledger. Independent of imported Parsed lots:
-- Scan/Extract must be able to record work before the first Parsed import.
CREATE TABLE IF NOT EXISTS checkpoint_lots (
    lot TEXT PRIMARY KEY, revision INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS checkpoint_units (
    lot TEXT NOT NULL REFERENCES checkpoint_lots(lot),
    step TEXT NOT NULL, unit TEXT NOT NULL,
    input_id TEXT NOT NULL, logical_version TEXT NOT NULL, config_id TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('pending','running','completed','interrupted','retry','failed','retired')),
    attempt INTEGER NOT NULL DEFAULT 0, failures INTEGER NOT NULL DEFAULT 0,
    max_failures INTEGER NOT NULL CHECK(max_failures > 0),
    result TEXT, error TEXT,
    PRIMARY KEY(lot,step,unit)
);
CREATE INDEX IF NOT EXISTS checkpoint_pending ON checkpoint_units(lot,step,unit)
    WHERE state IN ('pending','interrupted','retry');
CREATE INDEX IF NOT EXISTS checkpoint_state ON checkpoint_units(lot,step,state);
CREATE TABLE IF NOT EXISTS checkpoint_dependencies (
    lot TEXT NOT NULL, step TEXT NOT NULL, unit TEXT NOT NULL,
    parent_step TEXT NOT NULL, parent_unit TEXT NOT NULL,
    PRIMARY KEY(lot,step,unit,parent_step,parent_unit),
    FOREIGN KEY(lot,step,unit) REFERENCES checkpoint_units(lot,step,unit),
    FOREIGN KEY(lot,parent_step,parent_unit) REFERENCES checkpoint_units(lot,step,unit)
);
CREATE INDEX IF NOT EXISTS checkpoint_dependents
    ON checkpoint_dependencies(lot,parent_step,parent_unit);
