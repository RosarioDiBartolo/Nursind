"""Map unordered Batch responses by custom_id and publish the existing observations contract."""
from collections import Counter
import json
from pathlib import Path

from core.drive.io_json import write_json
from core.integration.openai_benchmark import observation_payload
from core.integration.openai_batch_plan import TERMINAL
from core.pipeline.fingerprints import fingerprint


def publish_batch_results(output,state):
    output=Path(output);settings=state['config']['settings']
    source={'type':'ai','model':settings['model'],'run_id':settings['run_id'],'agent':'openai_batch'}
    records={};raws={};terminal_ids=set();fatal=False
    for job in state['jobs']:
        allowed=set(job['pages'])
        if job['status'] in TERMINAL and job.get('downloaded'):
            terminal_ids.update(allowed)
        for kind in ('output_file_id','error_file_id'):
            path=output/'results'/(job['id']+'-'+kind+'.jsonl')
            if not path.exists():
                continue
            for line in path.read_text(encoding='utf-8-sig').splitlines():
                if not line.strip():
                    continue
                row=json.loads(line);ident=row.get('custom_id')
                if ident not in allowed:
                    raise ValueError('Risultato Batch con custom_id fuori dal job assegnato')
                if ident in records:
                    if fingerprint(records[ident])!=fingerprint(row):
                        raise ValueError('Risposte Batch duplicate discordanti')
                    continue
                records[ident]=row
                response=row.get('response') or {};code=response.get('status_code')
                if row.get('error') or not isinstance(code,int) or not 200<=code<300:
                    raw={'status':'error','error_type':'batch_request_error','http_status':code,
                         'error_code':(row.get('error') or {}).get('code')}
                    fatal = fatal or code in {401,403,404,429}
                else:
                    raw=response.get('body')
                    if not isinstance(raw,dict):
                        raise ValueError('Corpo della risposta Batch non valido')
                raws[ident]=raw
    pages=[];details=[];counts=Counter(succeeded=0,failed=0,pending=0);types=Counter()
    for ident,item in state['items'].items():
        raw=raws.get(ident)
        if raw is None and ident not in terminal_ids:
            counts['pending']+=1
            continue
        if raw is None:
            raw={'status':'error','error_type':'batch_result_missing'}
        folder=output/'pages'/ident
        write_json(str(folder/'response.json'),raw)
        payload,status,classification=observation_payload(raw,item['context'],source,
            contract=settings.get('contract','minimal'))
        write_json(str(folder/'observations.json'),payload)
        pages.extend(payload['pages']);counts['succeeded' if status=='ok' else 'failed']+=1
        if classification:
            types[classification['page_type']]+=1
        details.append(dict(custom_id=ident,status=status,page_ref=item['context']['page_ref'],
            usage=raw.get('usage'),response_id=raw.get('id'),document_classification=classification))
    finished=all(j['status'] in TERMINAL and j.get('downloaded') for j in state['jobs'])
    attention=fatal or any(j['status'] in {'uncertain','upload_error','failed'} for j in state['jobs'])
    path=output/('observations.json' if finished else 'observations.partial.json')
    write_json(str(path),dict(schema='nursind.observations.v2',source=source,pages=pages))
    report=dict(mode='openai_batch',completion_window='24h',contract=settings.get('contract','minimal'),
        status=('partial' if counts['failed'] else 'success') if finished else ('needs_attention' if attention else 'pending'),
        finished=finished,needs_attention=attention,counts=dict(counts),page_types=dict(types),
        jobs=dict(Counter(j['status'] for j in state['jobs'])),pages=details,output=str(path),
        report=str(output/'report.json'))
    if state.get('operation_error'):
        report.update(status='needs_attention',needs_attention=True,operation_error=state['operation_error'])
    write_json(str(output/'report.json'),report)
    return report
