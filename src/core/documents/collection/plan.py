"""Collect owns its plan. Scan alone publishes inventory changes."""
import json

from core.drive.io_json import load_json
from core.drive.index_downloads import resolve_index_pdf_source
from core.drive.text_extraction_csv import resolve_doc_json_path
from core.drive.scan.inventory import identity, initialize, read_inventory
from core.pipeline.checkpoint_plan import WorkKey, WorkUnit, register_plan
from core.pipeline.fingerprints import fingerprint

STEP = 'collect_pdfs'


def assignment_id(root_id, item):
    return fingerprint([root_id, item])


def prepare(cp, config, *, resume):
    root = config.paths.pipeline_root
    with cp.transaction() as db:
        initialize(db)
        db.execute("""CREATE TABLE IF NOT EXISTS collect_plans (
            lot TEXT PRIMARY KEY, revision TEXT NOT NULL, total INTEGER NOT NULL)""")
        # Keep the verified binding even when S1 invalidates a broken file receipt.
        db.execute("""CREATE TABLE IF NOT EXISTS collect_bindings (
            lot TEXT, unit TEXT, input_id TEXT, digest TEXT, revision TEXT, size INTEGER,
            PRIMARY KEY(lot,unit,input_id))""")
        previous = db.execute('SELECT revision,total FROM collect_plans WHERE lot=?', (cp.lot,)).fetchone()
        active = db.execute("""SELECT i.root_id,i.complete,u.state,u.result FROM scan_inventory i
            LEFT JOIN checkpoint_units u ON u.lot=i.lot AND u.step='scan' AND u.unit='@inventory'
            WHERE i.lot=?""", (cp.lot,)).fetchone()
    if active:
        root_id, complete, state, receipt = active
        if not complete or state not in (None, 'completed'):
            raise ValueError('scan_incomplete')
        if root_id != config.drive_root_id:
            raise ValueError('scan_root_mismatch')
        if receipt and resume and previous and json.loads(receipt)['result']['identity'] == previous[0]:
            return *previous, None

    inventory = read_inventory(root, require_complete=False)
    if not inventory['complete'] or inventory['report'].get('employee_failed') != 0:
        raise ValueError('scan_incomplete')
    if not config.drive_root_id or inventory['root_id'] != config.drive_root_id:
        raise ValueError('scan_root_mismatch')
    revision = identity(inventory)
    if active and receipt and json.loads(receipt)['result']['identity'] != revision:
        raise ValueError('scan_inconsistent')
    items = inventory['included']
    if previous and previous[0] == revision:
        return *previous, items
    units = []
    for key, item in items.items():
        if item.get('type') == 'folder':
            continue
        if item.get('file_id') and item['file_id'] != key:
            raise ValueError('scan_inconsistent')
        units.append(WorkUnit(WorkKey(STEP, key), assignment_id(inventory['root_id'], item),
                              'pdf-v1', 'source-v1'))
    with cp.transaction() as db:
        register_plan(db, cp.lot, units, replace_step=STEP)
        db.execute('INSERT OR REPLACE INTO collect_plans VALUES (?,?,?)', (cp.lot, revision, len(units)))
    return revision, len(units), items


def pending(cp, claims, items):
    """Load only claimed assignments and compatible historical receipts."""
    with cp.transaction() as db:
        for claim in claims:
            key = claim.key.unit
            item = items[key] if items is not None else json.loads(db.execute(
                "SELECT payload FROM scan_items WHERE lot=? AND file_id=? AND classification='included'",
                (cp.lot, key)).fetchone()[0])
            binding = db.execute("""SELECT digest,revision FROM collect_bindings
                WHERE lot=? AND unit=? AND input_id=?""", (cp.lot, key, claim.input_id)).fetchone()
            historical = db.execute("""SELECT result FROM checkpoint_units WHERE lot=?
                AND step='extract_documents' AND unit=? AND state='completed'""", (cp.lot, key)).fetchone()
            yield claim, dict(item, file_id=key), binding, json.loads(historical[0])['result'] if historical else None


class History:
    """Read the legacy Extract index lazily. Never write OCR artifacts."""
    def __init__(self, paths):
        self.paths = paths
        index = paths.documents_included_index
        self.files = load_json(str(index))['files'] if index.is_file() else {}

    def expected(self, doc, binding, historical):
        # Older unversioned receipts use the content hash as the only revision.
        if binding and binding[1] != binding[0]:
            doc['source_revision'] = binding[1]
        if historical is None:
            entry = self.files.get(doc['file_id'], {})
            relative = (entry.get('outputs') or {}).get('doc_json')
            if relative:
                path = resolve_doc_json_path(self.paths.documents_dir, relative)
                if path is None:
                    raise ValueError('invalid_history')
                if path.is_file():
                    payload = load_json(str(path))
                    if payload['source']['file_id'] != doc['file_id']:
                        raise ValueError('invalid_history')
                    historical = payload.get('extraction')
        expected = binding[0] if binding else None
        if historical and historical.get('source_sha256'):
            old, current = historical.get('source_revision'), doc.get('source_revision')
            if not old or not current or old == current:
                if expected and expected != historical['source_sha256']:
                    raise ValueError('source_pdf_hash_mismatch')
                if old and not current:
                    doc['source_revision'] = old
                return historical['source_sha256']
        return expected


def confirm(cp, claim, result, pdf):
    with cp.transaction() as db:
        cp.confirm(claim, result, artifacts=[pdf], db=db)
        db.execute('INSERT OR REPLACE INTO collect_bindings VALUES (?,?,?,?,?,?)',
                   (cp.lot, claim.key.unit, claim.input_id, result['source_sha256'],
                    result['source_revision'], result['size']))


def matches_binding(cp, db, key, result):
    binding = db.execute("""SELECT b.digest,b.size,b.revision FROM checkpoint_units u
        JOIN collect_bindings b USING(lot,unit,input_id)
        WHERE u.lot=? AND u.step=? AND u.unit=?""", (cp.lot, STEP, key.unit)).fetchone()
    _, archive, member = resolve_index_pdf_source(key.unit)
    return (binding == (result['source_sha256'], result['size'], result['source_revision'])
            and result['archive_file_id'] == archive and result['archive_member_path'] == member
            and result['lot'] == cp.lot and result['file_id'] == key.unit)


def valid_receipt(cp, store, db, key, result):
    path = store.path(result['source_sha256'])
    return (matches_binding(cp, db, key, result) and str(path) == result['pdf']
            and not path.is_symlink() and path.stat().st_size == result['size'])


def summary(cp):
    with cp.transaction() as db:
        hashes = dict(db.execute("""SELECT DISTINCT b.digest,b.size FROM checkpoint_units u
            JOIN collect_bindings b USING(lot,unit,input_id)
            WHERE u.lot=? AND u.step=? AND u.state='completed'""", (cp.lot, STEP)))
        states = dict(db.execute("""SELECT state,count(*) FROM checkpoint_units
            WHERE lot=? AND step=? GROUP BY state""", (cp.lot, STEP)))
        errors = dict(db.execute("""SELECT error,count(*) FROM checkpoint_units
            WHERE lot=? AND step=? AND state='failed' GROUP BY error""", (cp.lot, STEP)))
    return hashes, states, errors
