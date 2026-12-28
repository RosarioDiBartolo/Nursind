"""Opt-in historical page binding for diagnostics, never operational clearance."""
import json
from pathlib import Path

from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation
from core.tools.review_history_inventory import historical_binding
from core.workspace.page_state_storage import source_history, archive_history

LOT = 'Blocco 1/La Spezia/artifacts'


def diagnostic_history(db, runs, lot, audit):
    """Revalidate every detached row before narrowing a diagnostic lot hold.

    Fail closed on missing, additional, changed or unresolved ledger entries.
    Physical aliases and direct reviews remain protected, including inactive ones.
    """
    if lot != LOT:
        raise ValueError('detached_diagnostic_lot_not_allowed')
    ledger = json.loads(Path(audit).read_bytes())
    if (ledger.get('schema') != 'nursind.review_detached_binding_diagnostic.v1'
            or ledger.get('publication') != 'PROPOSAL_ONLY'
            or fingerprint({k:v for k,v in ledger.items() if k != 'digest'}) != ledger.get('digest')):
        raise ValueError('detached_audit_seal_invalid')
    rows = [dict(r) for r in db.execute('select * from detached_sources where lot=?', (lot,))]
    proofs = [r for r in ledger['rows'] if r['lot'] == lot]
    indexed = {r['source_id']:r for r in proofs}
    if not rows or len(indexed) != len(proofs) or set(indexed) != {r['id'] for r in rows}:
        raise ValueError('detached_audit_scope_changed')
    physical = set()
    with progress_operation('Attendance detached binding | immutable history', total=len(rows)) as progress:
        for row in rows:
            identity, proof = historical_binding(runs, row)
            attested = indexed[row['id']]
            if (attested['status'] != 'VERIFIED_CURRENT_MATCH' or attested['identity'] != identity
                    or attested['proof'] != proof or attested['generation'] != row['generation']
                    or attested['source_ref'] != identity['page_ref']):
                raise ValueError('detached_audit_proof_changed')
            current = db.execute("select p.number,json_extract(d.payload,'$.source_digest') sha "
                                 'from pages p join documents d on p.lot=d.lot and p.doc=d.id '
                                 'where p.lot=? and p.ref=?', (lot, identity['page_ref'])).fetchone()
            if current is None or (current['sha'], int(current['number'])) != (
                    identity['source_digest'], identity['original_page']):
                raise ValueError('detached_current_binding_changed')
            physical.add((identity['source_digest'], identity['original_page']))
            progress.advance()
        history = source_history(db, lot)
        history.pop(None, None)
        for row in db.execute("select p.ref,p.number,json_extract(d.payload,'$.source_digest') sha "
                              'from pages p join documents d on p.lot=d.lot and p.doc=d.id where p.lot=?', (lot,)):
            if (row['sha'], int(row['number'])) in physical:
                history.setdefault(row['ref'], []).append({'source':'verified_detached_physical_history'})
        for row in db.execute('select ref from sources where lot=? and active=1', (lot,)):
            history.setdefault(row['ref'], []).append({'source':'active_source'})
        for ref, record in archive_history(db, lot).items():
            if record[0] == 'REVIEWED':
                history.setdefault(ref, []).append({'source':'archived_review'})
        progress.finish(details=f'verified={len(rows)} protected_refs={len(history)} operational_clearance=0')
    return history, ledger['digest']
