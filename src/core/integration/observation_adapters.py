"""Deterministic adapters for VLM lines and previously extracted notebook rows."""
from core.integration.observation_contract import SCHEMA, PAGE_STATES, normalize_observation


def text_page(text, *, status='ok'):
    if not isinstance(status,str) or status not in PAGE_STATES:
        raise ValueError('Stato inferenza non valido')
    lines=[line.strip() for line in text.splitlines() if line.strip() not in ('','```','```text')] if isinstance(text,str) else []
    if not lines:
        return {'status': 'error' if status=='ok' else status, 'observations': []}
    if lines == ['NONE']:
        return {'status':status, 'observations': []}
    result, errors = [], []
    for number,line in enumerate(lines,1):
        try:
            parts=line.split(); hhmm=parts[0].replace(':','').replace('.','')
            if len(hhmm)!=4 or not hhmm.isdigit(): raise ValueError('HHMM non valido')
            raw=dict(type='event',time=hhmm[:2]+':'+hhmm[2:],direction=None,day=None)
            if len(parts)>1:
                if parts[1] not in ('E','U','?'): raise ValueError('Direzione non valida')
                raw['direction']=None if parts[1]=='?' else parts[1]
            if len(parts)>2:
                if parts[2]!='-':
                    if not parts[2].isdigit() or not 1<=int(parts[2])<=31:
                        errors.append({'line':number,'raw':line,'reason':'Giorno non valido, mantenuto irrisolto'})
                    else: raw['day']=int(parts[2])
            coords=parts[3:]
            if coords and not all(v=='-' for v in coords):
                try:
                    if len(coords) not in (2,4) or any(v=='-' for v in coords): raise ValueError('Coordinate parziali')
                    key='point' if len(coords)==2 else 'bbox'
                    raw[key]=[float(v)/1000 for v in coords]
                    normalize_observation(raw)
                except ValueError:
                    raw.pop('point',None);raw.pop('bbox',None)
                    errors.append({'line':number,'raw':line,'reason':'Posizione non valida, mantenuta irrisolta'})
            result.append(normalize_observation(raw))
        except (ValueError,TypeError) as exc:
            errors.append({'line':number,'raw':line,'reason':str(exc)})
    actual=status if status!='ok' or not errors else 'partial' if result else 'error'
    return {'status':actual,'observations':result, **({'metadata':{'adapter_errors':errors}} if errors else {})}


def notebook_page(payload):
    """Accept saved events with the published benchmark aliases, not guessed units."""
    if not isinstance(payload,dict) or not isinstance(payload.get('observations',payload.get('events')),list):
        raise ValueError('Pagina notebook richiede events/observations e stato inferenza')
    space=payload.get('coordinate_space')
    if space not in (None,'rendered_pdf_normalized_top_left','pdf_rendered_normalized_top_left'):
        raise ValueError('Sistema di coordinate notebook non riconosciuto')
    status = payload.get('status', payload.get('inference_status'))
    if payload.get('truncated') is True or payload.get('finish_reason') in {'length','max_tokens'}:
        status='truncated'
    if not isinstance(status,str) or status not in PAGE_STATES:
        raise ValueError('Stato inferenza esplicito richiesto')
    result, errors, originals = [], [], []
    for number,row in enumerate(payload.get('observations',payload.get('events')),1):
        try:
            if not isinstance(row,dict):
                raise ValueError('Riga notebook non valida')
            raw = {k:row[k] for k in ('type','time','direction','date','day','point','bbox','value') if k in row}
            raw.setdefault('type','event')
            aliases = {'day_observed':'day','point_pdf_norm':'point','bbox_pdf_norm':'bbox'}
            for old,new in aliases.items():
                if old in row:
                    if new in raw and raw[new] != row[old]:
                        raise ValueError('Alias discordanti')
                    raw[new] = row[old]
            for old,new in (('raw_point_pdf_norm','point'),('raw_bbox_pdf_norm','bbox')):
                if old in row: raw[new]=row[old]
            if isinstance(raw.get('time'),str) and len(raw['time'])==4 and raw['time'].isdigit():
                raw['time'] = raw['time'][:2]+':'+raw['time'][2:]
            if raw.get('direction')=='?': raw['direction']=None
            if raw.get('day')=='-': raw['day']=None
            normalized = normalize_observation(raw)
            # OCR refinements are retained as untrusted metadata, never as the original position.
            result.append(normalized)
            originals.append(row)
        except (ValueError,TypeError) as exc:
            errors.append({'row':number,'raw':row,'reason':str(exc)})
    if status=='ok' and errors: status='partial' if result else 'error'
    return {'status':status,'observations':result,
            'metadata':{'notebook_page':{k:v for k,v in payload.items() if k not in ('events','observations')},
                        'original_events':originals,'adapter_errors':errors}}


def adapt_page(payload, context, source, *, format='text', status='ok'):
    """Context is supplied by the orchestrator, never parsed from model output."""
    if isinstance(payload,dict):
        for k in ('page_ref','source_digest','revision'):
            if payload.get(k) is not None and payload[k]!=context.get(k):
                raise ValueError('Contesto notebook discordante dal manifest orchestratore')
    page = text_page(payload,status=status) if format=='text' else notebook_page(payload) if format=='notebook' else None
    if page is None: raise ValueError('Formato adattatore sconosciuto')
    if not isinstance(context,dict) or not all(context.get(k) for k in ('page_ref','revision','source_digest')):
        raise ValueError('Contesto orchestratore incompleto')
    page.update({k:context[k] for k in ('page_ref','revision','source_digest')})
    return {'schema':SCHEMA,'source':source,'pages':[page]}


def adapt_notebook(payload, contexts, source):
    records=payload if isinstance(payload,list) else payload.get('pages') if isinstance(payload,dict) and 'pages' in payload else [payload]
    if not isinstance(records,list): raise ValueError('Pagine notebook non valide')
    result={'schema':SCHEMA,'source':source,'pages':[]}
    for record in records:
        if not isinstance(record,dict): raise ValueError('Pagina notebook non valida')
        matches=[c for c in contexts if (record.get('page_ref') and c.get('page_ref')==record['page_ref']) or
                 (record.get('review_page_id') and c.get('review_page_id')==record['review_page_id'])]
        if not matches and len(contexts)==len(records)==1 and not record.get('page_ref') and not record.get('review_page_id'):
            matches=contexts
        if len(matches)!=1: raise ValueError('Associazione pagina notebook/manifest non univoca')
        converted=adapt_page(record,matches[0],source,format='notebook')
        result['pages'].extend(converted['pages'])
    return result
