"""Shared effective replay for snapshot consistency and legacy admission checks."""
import logging
from collections import Counter
from core.integration.revision_engine import is_entity_revision

logger=logging.getLogger(__name__)


def materialized(root, history):
    from core.semantic.source import current_parsed
    from core.semantic.publication import read_documents
    from core.semantic.merge import merge_documents
    parsed=current_parsed(root)
    documents,report,_,_,_=merge_documents(list(read_documents(root,'parsed',parsed)),history,parsed=parsed)
    return {p['page_ref']:p for d in documents for p in d['pages']},report


def guard_legacy(root, history, pending, report, origin):
    if not pending or not any(is_entity_revision(i) for i in history): return report,pending
    logger.info('Integrazioni | verifica materializzabilita con revisioni interne | nuove=%d',len(pending))
    _,before=materialized(root,history)
    _,after=materialized(root,history+[dict(i,source_origin=origin) for i in pending])
    protected={i['revision_id'] for i in before['history'] if is_entity_revision(i) and i['status']=='active'}
    blocked={i['page_ref'] for i in after['history'] if i.get('revision_id') in protected and i['status']!='active'}
    identifiers={i['proposal_id'] for i in pending}
    blocked.update(i['page_ref'] for i in after['history'] if i.get('proposal_id') in identifiers and i['status']!='active')
    rejected={i['proposal_id'] for i in pending if i['page_ref'] in blocked}
    for row in report['results']:
        if row['proposal_id'] in rejected:
            row.update(code='CONFLICT',reason='Proposta incompatibile con le revisioni effettive')
    report['counts']=dict(Counter(r['code'] for r in report['results']))
    return report,[i for i in pending if i['proposal_id'] not in rejected]
