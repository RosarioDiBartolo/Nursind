"""Operator-controlled acceptance of internal revisions under the existing lot lease."""
from core.drive.io_json import write_json
from core.events.extraction.versioning import utc_now
from core.integration.observation_contract import SCHEMA
from core.integration.revision_engine import OPERATION, is_entity_revision
from core.integration.revision_values import RANK, validate_changes
from core.integration.review_policy import review_policies
from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation


def submit_entity_revision(root, request, *, origin='manual_integration'):
    from core.integration.service import current, HISTORY
    from core.semantic.source import current_parsed
    from core.semantic.publication import read_documents
    from core.semantic.merge import merge_documents
    if origin not in RANK or origin=='parser': raise ValueError('Origine revisione non valida')
    allowed={'page_ref','revision','source_digest','expected_history','action','target_id','expected_entity',
             'changes','observation_ids','depends_on','revokes','reason'}
    if not isinstance(request,dict) or set(request)-allowed:
        raise ValueError('Richiesta revisione non valida')
    action=request.get('action')
    if not isinstance(action,str) or action not in {'CREATE','UPDATE','DELETE','REVOKE'}: raise ValueError('Operazione non valida')
    reason=request.get('reason')
    if not isinstance(reason,str) or not reason.strip() or len(reason)>4000: raise ValueError('Motivazione richiesta')
    if action in {'CREATE','UPDATE'}: validate_changes(request.get('changes'))
    elif request.get('changes'): raise ValueError('Attributi su operazione non modificativa')
    if action=='CREATE' and not request['changes'].get('time'): raise ValueError('CREATE richiede time')
    if action=='DELETE' and origin!='manual_integration': raise ValueError('Esclusione richiede verifica manuale esplicita')
    for field in ('observation_ids','depends_on'):
        if not isinstance(request.get(field,[]),list) or any(not isinstance(i,str) for i in request.get(field,[])):
            raise ValueError('Riferimenti revisione non validi')
    with progress_operation(f'Entity revision | {root}') as progress, current(root) as (views, history):
        view=views.get(request.get('page_ref'))
        if not view or view['page'].get('source_mismatch') or not request.get('source_digest') or request['source_digest']!=view['page'].get('source_digest') or request.get('revision')!=view['revision']:
            raise ValueError('Identita o revisione pagina cambiata')
        item={k:v for k,v in request.items() if k!='expected_history'}
        item.update(operation=OPERATION,source_origin=origin)
        item['revision_id']=fingerprint([item,request.get('expected_history')])
        duplicate=next((i for i in history if is_entity_revision(i) and i['revision_id']==item['revision_id']),None)
        if duplicate:
            progress.finish(details='duplicata=1 | persistite=0')
            return {**duplicate,'duplicate':True}
        if request.get('expected_history')!=fingerprint(history): raise ValueError('Storico cambiato: aggiornare Inspector')
        if action!='REVOKE' and not review_policies(views,history)[request['page_ref']]['can_review']:
            raise ValueError('Pagina chiusa alle revisioni: riaprire prima di modificare entita')
        parsed=current_parsed(root); documents=list(read_documents(root,'parsed',parsed))
        before, _, _, _, _=merge_documents(documents,history,parsed=parsed)
        page=next(p for d in before for p in d['pages'] if p['page_ref']==item['page_ref'])
        entities={e['id']:e for e in page['entities']}
        if action in {'UPDATE','DELETE'} and (item.get('target_id') not in entities or
                item.get('expected_entity')!=fingerprint(entities[item['target_id']])):
            raise ValueError('Entita cambiata o assente')
        if action=='REVOKE' and not any(i.get('revision_id')==item.get('revokes') and i['page_ref']==item['page_ref'] for i in history if is_entity_revision(i)):
            raise ValueError('Revisione da revocare assente')
        if origin=='ai_integration' and action in {'CREATE','UPDATE'}:
            support=[i for i in page.get('observations',[]) if i['observation_id'] in item.get('observation_ids',[])]
            if not support or len(support)!=len(set(item.get('observation_ids',[]))): raise ValueError('Evidenza AI richiesta')
            if any(i.get('schema')!=SCHEMA for i in support): raise ValueError('Osservazione v2 richiesta per proposta AI')
            states={'MISSING'} if action=='CREATE' else {'MATCHED','DIFFERENT'}
            if any(i['reconciliation']['state'] not in states for i in support): raise ValueError('Associazione AI non univoca')
            if action=='UPDATE' and any(i['reconciliation']['candidate_ids']!=[item['target_id']] for i in support):
                raise ValueError('Target non corroborato dalle osservazioni')
            for key,value in item['changes'].items():
                if key=='position':
                    if not any(value=={k:i[k] for k in ('point','bbox') if i.get(k)} for i in support):
                        raise ValueError('Posizione non osservata')
                elif key=='date' and not any(i.get('date')==value for i in support) and any(i.get('association',{}).get('date')==value for i in support):
                    evidence=next(i for i in support if i.get('association',{}).get('date')==value)
                    association=evidence['association']
                    item.setdefault('attribute_sources',{})['date']=dict(
                        origin='parser' if association.get('date_entity_id') else origin,
                        entity_id=association.get('date_entity_id') or association.get('period_entity_id'),
                        method=association.get('date_method','row_date'),observation_id=evidence['observation_id'])
                elif not any(i.get(key) is not None and i[key]==value for i in support):
                    raise ValueError('Attributo AI non direttamente osservato; risolvere manualmente')
        item['accepted_at']=utc_now()
        _, report, _, _, _=merge_documents(documents,history+[item],parsed=parsed)
        result=next(i for i in report['history'] if i.get('revision_id')==item['revision_id'])
        if result['status']!='active': raise ValueError('Revisione non applicabile: '+', '.join(result.get('conflict_reasons',[])))
        write_json(str(root/HISTORY),history+[item])
        progress.finish(details=f"persistite=1 | azione={action} | output={root/HISTORY}")
        return result
