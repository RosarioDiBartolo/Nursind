"""Durable Batch API plan and bounded, temporary JSONL request files."""
import json
from pathlib import Path

from core.drive.fs_utils import atomic_output
from core.drive.io_json import write_json
from core.integration.openai_benchmark import request_settings, request_identity, request_body
from core.integration.review_page_identity import unique_pages
from core.pipeline.fingerprints import fingerprint, file_digest
from core.pipeline.progress import progress_operation
from core.pipeline.task_store import run_lease

TERMINAL = frozenset({'completed','failed','expired','cancelled'})


def load_plan(output):
    return json.loads((Path(output)/'batch-state.json').read_text(encoding='utf-8'))


def save_plan(output, state):
    write_json(str(Path(output)/'batch-state.json'),state)


def prepare_batch_run(pages, output, *, run_id, model='gpt-6.1-terra', reasoning_effort='low',
                      max_output_tokens=8000, max_requests=100, max_file_bytes=180_000_000,
                      contract='minimal'):
    """Local-only preparation. No Files API upload and no generation."""
    if not 1 <= max_requests <= 50000 or not 1 <= max_file_bytes < 200_000_000:
        raise ValueError('Limiti Batch non validi: max 50000 richieste e meno di 200 MB')
    output=Path(output);settings=request_settings(run_id,model,reasoning_effort,max_output_tokens,
                                                contract=contract)
    with progress_operation('OpenAI Batch | preparazione locale',total=len(pages)) as progress, run_lease(output/'.batch.lock'):
        inventory={}
        for item in unique_pages(pages):
            if 'pdf_source' not in item:
                raise ValueError('Usare le pagine del pacchetto ZIP, senza copie PDF aggiuntive')
            ident=request_identity(item,settings)
            inventory[ident]=item
            progress.advance()
        if not inventory:
            raise ValueError('Nessuna pagina selezionata')
        config=dict(settings=settings,inventory=fingerprint(inventory),max_requests=max_requests,
                    max_file_bytes=max_file_bytes,mode='openai_batch',completion_window='24h')
        if (output/'batch-state.json').exists():
            old=load_plan(output)
            if old['config'] != config:
                raise ValueError('Cartella Batch di altra configurazione o pacchetto: usare un nuovo RUN_ID')
            state=old
        else:
            ids=sorted(inventory)
            jobs=[dict(id=fingerprint(ids[i:i+max_requests]),pages=ids[i:i+max_requests],status='pending')
                  for i in range(0,len(ids),max_requests)]
            state=dict(schema='nursind.openai-batch.v1',config=config,items=inventory,jobs=jobs)
            save_plan(output,state)
        progress.finish(details=f'pagine={len(inventory)} | job pianificati={len(state["jobs"])}'
                        f' | contratto={contract} | output={output}')
    return dict(pages=len(inventory),jobs=len(state['jobs']),output=str(output),mode='openai_batch',
                contract=contract)


def build_input(output,state,job):
    """Serialize one job only; split oversized jobs without resending any page."""
    output=Path(output)
    path=output/'requests'/(job['id']+'.jsonl')
    count, size = 0, 0
    with atomic_output(path,mode='wb') as handle:
        for ident in job['pages']:
            line=(json.dumps(dict(custom_id=ident,method='POST',url='/v1/responses',
                body=request_body(state['items'][ident],state['config']['settings'])),
                ensure_ascii=False,separators=(',',':'))+'\n').encode('utf-8')
            if len(line)>state['config']['max_file_bytes']:
                raise ValueError('Singola pagina oltre il limite del file Batch')
            if size+len(line)>state['config']['max_file_bytes']:
                break
            handle.write(line);size+=len(line);count+=1
    if count<len(job['pages']):
        tail=job['pages'][count:]
        job['pages']=job['pages'][:count]
        # Keep job ID stable: it is already the durable remote recovery key.
        state['jobs'].insert(state['jobs'].index(job)+1,
            dict(id=fingerprint(tail),pages=tail,status='pending'))
    job.update(input_sha256=file_digest(path),input_bytes=size)
    save_plan(output,state)
    return path
