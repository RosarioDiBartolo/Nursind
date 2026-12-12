"""Batch-only remote transport with durable send markers and ambiguous-send recovery."""
from pathlib import Path
import logging

from core.drive.fs_utils import atomic_output
from core.integration.openai_batch_plan import build_input, save_plan, TERMINAL
from core.integration.openai_diagnostics import api_error

logger=logging.getLogger(__name__)


def submit_job(output,state,job,client,progress):
    """Never uses responses.create. A known/uncertain Batch job is never resent."""
    if job.get('batch_id') or job['status'] not in {'pending','uploaded'}:
        return
    try:
        if not job.get('input_file_id'):
            progress.set_activity('preparazione JSONL del prossimo job')
            path=build_input(output,state,job)
            job['status']='uploading';save_plan(output,state)
            progress.set_activity('attesa upload file Batch a OpenAI')
            with path.open('rb') as handle:
                uploaded=client.files.create(file=(path.name,handle),purpose='batch')
            job.update(input_file_id=uploaded.id,status='uploaded')
            save_plan(output,state)
        job['status']='creating';save_plan(output,state)
        progress.set_activity('attesa creazione job Batch, finestra 24h')
        batch=client.batches.create(input_file_id=job['input_file_id'],endpoint='/v1/responses',
            completion_window='24h',metadata={'nursind_job':job['id']})
        job.update(batch_id=batch.id,status=batch.status)
        job.pop('submission_error',None)
        save_plan(output,state)
        # Input is reproducible from the original ZIP; avoid retaining another GB.
        path=Path(output)/'requests'/(job['id']+'.jsonl')
        try:
            path.unlink(missing_ok=True)
        except OSError:
            logger.warning('OpenAI Batch | job accettato; rimozione JSONL locale rinviata')
        logger.info('OpenAI Batch | job accettato | pagine=%d | stato=%s',len(job['pages']),job['status'])
    except Exception as exc:
        phase=job['status']
        job.update(status='uncertain' if phase=='creating' else 'upload_error',submission_error=api_error(exc))
        save_plan(output,state)
        logger.error('OpenAI Batch | invio non completato | fase=%s | tipo=%s',phase,type(exc).__name__)


def recover_uncertain(output,state,client,progress):
    uncertain=[j for j in state['jobs'] if j['status'] in {'creating','uncertain'} and not j.get('batch_id')]
    if not uncertain:
        return
    progress.set_activity('ricerca job gia creati: nessun reinvio')
    matches={j['id']:[] for j in uncertain}
    for batch in client.batches.list(limit=100):
        key=(batch.metadata or {}).get('nursind_job')
        if key in matches:
            matches[key].append(batch)
    for job in uncertain:
        found=matches[job['id']]
        if len(found)==1 and found[0].input_file_id==job.get('input_file_id') and found[0].endpoint=='/v1/responses':
            job.update(batch_id=found[0].id,status=found[0].status)
            job.pop('submission_error',None)
            save_plan(output,state)
            try:
                (Path(output)/'requests'/(job['id']+'.jsonl')).unlink(missing_ok=True)
            except OSError:
                logger.warning('OpenAI Batch | job recuperato; rimozione JSONL locale rinviata')
        else:
            job['status']='uncertain'
    save_plan(output,state)


def refresh_jobs(output,state,client,progress):
    for job in state['jobs']:
        if not job.get('batch_id') or job.get('downloaded'):
            continue
        progress.set_activity('attesa stato Batch remoto')
        batch=client.batches.retrieve(job['batch_id'])
        if batch.input_file_id != job['input_file_id'] or batch.endpoint!='/v1/responses':
            raise ValueError('Identita del job remoto diversa dal checkpoint')
        raw=batch.model_dump(mode='json')
        job.update(status=batch.status,remote=raw)
        save_plan(output,state)
        if batch.status not in TERMINAL:
            continue
        for key in ('output_file_id','error_file_id'):
            if raw.get(key):
                path=Path(output)/'results'/(job['id']+'-'+key+'.jsonl')
                if not path.exists():
                    progress.set_activity('attesa download risultati Batch')
                    content=client.files.content(raw[key])
                    with atomic_output(path,mode='wb') as handle:
                        for chunk in content.iter_bytes():
                            handle.write(chunk)
        job['downloaded']=True
        save_plan(output,state)
