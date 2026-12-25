"""Explicit, fail-closed projection compatibility for evidence editor upgrades.

Only exact old checkpoints for the same Parsed digest and ordered source IDs
can be advanced. First upgrade excludes all human/post-AI documents; the
missing-row upgrade changes only explicit new row sources. Unknown policy
pairs (including future changes) fall back to normal rebuild.
"""
from collections import defaultdict
from core.pipeline.fingerprints import fingerprint
from core.workspace.projection import POLICY, identities

# Exact fingerprints measured on the Windows checkout: first evidence editor.
PREVIOUS_COMPOSITION = 'a8117358c2eff858fb9898f0aa21820982ab9e88bee1867fead5849bf4b3188e'
PREVIOUS_PROJECTION = '81d7b1cd070a27fdcbb7aad54df6779ca145a3bf628bc9a40ebcfe8eb4cee474'
PREVIOUS = fingerprint([PREVIOUS_COMPOSITION, PREVIOUS_PROJECTION])
TARGET = 'ec6057d7e5c633cdf9fea1b2d139566416dab1b49404611f840d7a2911fbf8da'

# Missing daily rows release. Existing evidence behavior is unchanged unless
# a document contains the new row-source operations. Do not equate different
# line-ending policies or infer compatibility from an implementation version.
ROW_PREVIOUS_COMPOSITION = 'db6261220b7dcff4d9530a38b62fe05a51a0c76307318f314b6a3ee2aa8df29d'
ROW_PREVIOUS_PROJECTION = '6c3c7707dfeff20ae2a8384d3be5f1b1cdfc6b0c5bc46dcb6fbb18e978ba51f0'
ROW_PREVIOUS = fingerprint([ROW_PREVIOUS_COMPOSITION,ROW_PREVIOUS_PROJECTION])
ROW_TARGET = '7a12bbc556f1e1767c7991fe6dcf0504ef4641494d4d942853dce4d68ef088ea'
TOKEN_TARGET = '976e0ad76ab7f42531d9670f22f4da2f0b79be4c07e7ffc2381a74efc8630602'
ROW_OPERATIONS = {'MISSING_ROW_CANDIDATE','MISSING_ROW_RESOLUTION'}


def previous_identities(document_hash, source_ids, composition_policy=PREVIOUS_COMPOSITION, projection_policy=PREVIOUS_PROJECTION):
    composition = fingerprint([composition_policy, document_hash, source_ids])
    return composition, fingerprint([composition, projection_policy])


def advance_compatible_documents(db, lot, hashes):
    """Only called inside the refresh transaction; never accepts unsealed rows."""
    row = db.execute('SELECT projection_policy FROM lots WHERE id=?', (lot,)).fetchone()
    if row is None:return 0
    if POLICY in (TARGET,ROW_TARGET,TOKEN_TARGET) and row[0]==PREVIOUS:
        previous_composition,previous_projection=PREVIOUS_COMPOSITION,PREVIOUS_PROJECTION
        legacy=True
    elif POLICY in (ROW_TARGET,TOKEN_TARGET) and row[0]==ROW_PREVIOUS:
        previous_composition,previous_projection=ROW_PREVIOUS_COMPOSITION,ROW_PREVIOUS_PROJECTION
        legacy=False
    else:return 0
    old = {r[0]: (r[1], r[2]) for r in db.execute(
        'SELECT doc,composition_key,projection_key FROM document_projection WHERE lot=?', (lot,))}
    active = defaultdict(list)
    excluded = set()
    for doc, ident, manual, operation, candidate in db.execute('''SELECT p.doc,s.id,
        s.origin='manual' OR (s.kind='history' AND coalesce(json_extract(s.payload,'$.workspace_after_ai'),0)=1),
        CASE WHEN s.kind='history' THEN json_extract(s.payload,'$.operation') END,
        json_extract(s.payload,'$.clock_candidate_resolution') IS NOT NULL
        FROM sources s JOIN pages p ON p.lot=s.lot AND p.ref=s.ref
        WHERE s.lot=? AND s.active=1 ORDER BY s.rowid''', (lot,)):
        active[doc].append(ident)
        if (legacy and manual) or operation in ROW_OPERATIONS or candidate:
            excluded.add(doc)
    updates = []
    for doc, digest in hashes.items():
        if doc in excluded or old.get(doc) != previous_identities(digest, active[doc],previous_composition,previous_projection):
            continue
        keys = identities(digest, [dict(id=ident, active=True) for ident in active[doc]])
        updates.append((*keys, lot, doc, *old[doc]))
    db.executemany('''UPDATE document_projection SET composition_key=?,projection_key=?
        WHERE lot=? AND doc=? AND composition_key=? AND projection_key=?''', updates)
    return len(updates)
