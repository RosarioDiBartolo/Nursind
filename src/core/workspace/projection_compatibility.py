"""Explicit, fail-closed projection compatibility for the evidence editor release.

The 8bfd0ee policy change adds a zero-default coverage counter and new manual
operations. Documents with any active manual or post-AI source are deliberately
recomposed. For the other documents, only the exact old checkpoint for the same
Parsed digest and ordered active source IDs can be advanced. A different
policy pair (including a future change) falls back to the normal rebuild.
"""
from collections import defaultdict
from core.pipeline.fingerprints import fingerprint
from core.workspace.projection import POLICY, identities

# Exact fingerprints measured on the Windows checkout before/after 8bfd0ee.
# Other line-ending policies are intentionally not implicitly declared compatible.
PREVIOUS_COMPOSITION = 'a8117358c2eff858fb9898f0aa21820982ab9e88bee1867fead5849bf4b3188e'
PREVIOUS_PROJECTION = '81d7b1cd070a27fdcbb7aad54df6779ca145a3bf628bc9a40ebcfe8eb4cee474'
PREVIOUS = fingerprint([PREVIOUS_COMPOSITION, PREVIOUS_PROJECTION])
TARGET = 'ec6057d7e5c633cdf9fea1b2d139566416dab1b49404611f840d7a2911fbf8da'


def previous_identities(document_hash, source_ids):
    composition = fingerprint([PREVIOUS_COMPOSITION, document_hash, source_ids])
    return composition, fingerprint([composition, PREVIOUS_PROJECTION])


def advance_compatible_documents(db, lot, hashes):
    """Only called inside the refresh transaction; never accepts unsealed rows."""
    row = db.execute('SELECT projection_policy FROM lots WHERE id=?', (lot,)).fetchone()
    if POLICY != TARGET or row is None or row[0] != PREVIOUS:
        return 0
    old = {r[0]: (r[1], r[2]) for r in db.execute(
        'SELECT doc,composition_key,projection_key FROM document_projection WHERE lot=?', (lot,))}
    active = defaultdict(list)
    excluded = set()
    for doc, ident, manual in db.execute('''SELECT p.doc,s.id,
        s.origin='manual' OR (s.kind='history' AND coalesce(json_extract(s.payload,'$.workspace_after_ai'),0)=1)
        FROM sources s JOIN pages p ON p.lot=s.lot AND p.ref=s.ref
        WHERE s.lot=? AND s.active=1 ORDER BY s.rowid''', (lot,)):
        active[doc].append(ident)
        if manual:
            excluded.add(doc)
    updates = []
    for doc, digest in hashes.items():
        if doc in excluded or old.get(doc) != previous_identities(digest, active[doc]):
            continue
        keys = identities(digest, [dict(id=ident, active=True) for ident in active[doc]])
        updates.append((*keys, lot, doc, *old[doc]))
    db.executemany('''UPDATE document_projection SET composition_key=?,projection_key=?
        WHERE lot=? AND doc=? AND composition_key=? AND projection_key=?''', updates)
    return len(updates)
