"""Cross-check only unresolved manual decisions against sealed Effective generations."""
from collections import Counter, defaultdict
from contextlib import closing
from hashlib import sha256
import json

from core.pipeline.fingerprints import fingerprint
from core.semantic.manual_gap_review import reviewed_gaps
from core.semantic.page_classification import evidence_identity
from core.tools.review_campaign_exclusion import physical_identity
from core.tools.review_history_inventory import _safe_under, _source_id
from core.tools.review_pilot_inputs import connect


def _sources(db, unresolved):
    groups = defaultdict(list)
    for receipt in unresolved:
        table, ident, *generation = receipt.split(':')
        if table == 'sources' and not generation:
            raw = db.execute('select lot,ref,kind,payload from sources where id=?',(ident,)).fetchone()
            lot, ref, kind, payload = raw
            source = dict(lot=lot,ref=ref,kind=kind,payload=json.loads(payload))
        elif table == 'detached_sources' and len(generation)==1:
            raw = db.execute('select payload from detached_sources where id=? and generation=?',
                             (ident,generation[0])).fetchone()
            source = json.loads(raw[0])
        else:
            raise ValueError('unsupported_manual_receipt')
        if _source_id(source) != ident:
            raise ValueError('history_source_changed')
        groups[source['lot'], source['ref'].rpartition('#p')[0]].append((receipt,source))
    return groups


def _proof(source, page):
    payload = source['payload']
    if payload.get('schema') == 'nursind.page-classification.v1':
        return 'CLASSIFICATION_HASH' if payload['evidence']==evidence_identity(page) else None
    if source['kind']=='review' and payload and payload == reviewed_gaps(page):
        return 'GAP_HASHES'
    return None


def reconcile(paths, inventory, progress, runs):
    """Preserve old proof requirements. A matching ref or empty review is not a seal."""
    with closing(connect(paths['snapshot'])) as db:
        if int(db.execute("select value from metadata where key='revision'").fetchone()[0]) != inventory.revision:
            raise ValueError('snapshot_revision_changed')
        groups = _sources(db,inventory.unresolved)
    progress.phase('R1 | decisioni manuali per documento', total=len(groups))
    evidence, counts, holds = [], Counter(), set()
    for (lot,doc), items in groups.items():
        root = _safe_under(runs, lot)
        rel = 'docs/'+fingerprint(doc)+'.json'
        keys = defaultdict(set)
        proofs = defaultdict(list)
        for receipt in sorted((root/'effective'/'generations').glob('*/.complete.json')):
            path = _safe_under(receipt.parent,rel)
            if not path.is_file() or path.stat().st_size>96_000_000:
                continue
            seal = json.loads(receipt.read_bytes())
            raw = path.read_bytes()
            digest = sha256(raw).hexdigest()
            if seal['generation']!=receipt.parent.name or seal['files'].get(rel)!=digest:
                raise ValueError('effective_seal_mismatch')
            document = json.loads(raw)
            if document['document_id']!=doc:
                raise ValueError('effective_document_mismatch')
            pages = {p['page_ref']:p for p in document['pages']}
            if len(pages)!=len(document['pages']):
                raise ValueError('ambiguous_historical_page')
            for ident,source in items:
                page = pages.get(source['ref'])
                if not page:
                    continue
                record = page['page_record']
                key = physical_identity(dict(source_digest=record.get('source_digest'),
                                             page_ref=source['ref'], original_page=int(record['page_no'])))
                if not key or record.get('source_mismatch'):
                    continue
                keys[ident].add(key)
                holds.add(key)
                method = _proof(source,page)
                if method:
                    proofs[ident].append(dict(method=method, page=key, document_sha256=digest,
                                              generation=seal['generation']))
            del pages, document, raw
        for ident,source in items:
            matches = proofs[ident]
            result = ('MATCHED' if matches and len(keys[ident])==1 else
                      'NO_BOUND_PROOF' if not matches else 'AMBIGUOUS')
            counts[result] += 1
            evidence.append(dict(receipt=ident, status=result, prior=inventory.unresolved[ident],
                                 historical_keys=sorted(keys[ident]), matches=matches))
        progress.advance()
    return dict(counts=dict(counts), receipts=evidence, protected_keys=sorted(holds),
                publication='DIAGNOSTIC_ONLY')
