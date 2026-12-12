"""Batch API coordinator: resume, schedule bounded jobs, collect and wait without resending."""
import logging
from pathlib import Path
from time import monotonic, sleep

from core.integration.openai_batch_plan import load_plan, save_plan, TERMINAL
from core.integration.openai_batch_remote import submit_job, recover_uncertain, refresh_jobs
from core.integration.openai_batch_results import publish_batch_results
from core.integration.openai_diagnostics import api_error
from core.pipeline.progress import progress_operation
from core.pipeline.task_store import run_lease

logger=logging.getLogger(__name__)


def advance_batches(output,client,*,max_inflight=4,submit=True,retry_uploads=False):
    """One short status/recovery/submit cycle; known jobs are never recreated."""
    if max_inflight<1:
        raise ValueError('MAX_INFLIGHT_BATCHES deve essere positivo')
    output=Path(output)
    with progress_operation('OpenAI Batch | stato e coordinamento') as progress, run_lease(output/'.batch.lock'):
        state=load_plan(output)
        state.pop('operation_error',None)
        for job in state['jobs']:
            if job['status']=='uploading':
                job['status']='upload_error'  # No batch create was reached.
            if retry_uploads and job['status']=='upload_error' and not job.get('batch_id'):
                job['status']='uploaded' if job.get('input_file_id') else 'pending'
        save_plan(output,state)
        try:
            recover_uncertain(output,state,client,progress)
            refresh_jobs(output,state,client,progress)
            report=publish_batch_results(output,state)
            if submit and not report['needs_attention']:
                active=sum(j['status'] not in TERMINAL|{'pending','uploaded'} for j in state['jobs'])
                for job in list(state['jobs']):
                    if active>=max_inflight:
                        break
                    if job['status'] in {'pending','uploaded'}:
                        submit_job(output,state,job,client,progress)
                        active+=1
                        if job['status'] in {'uncertain','upload_error'}:
                            break
        except Exception as exc:
            state['operation_error']=api_error(exc)
            save_plan(output,state)
            logger.error('OpenAI Batch | operazione interrotta | tipo=%s',type(exc).__name__)
            if isinstance(exc,ValueError):
                raise
        report=publish_batch_results(output,state)
        progress.finish(status='success' if report['status']=='success' else
                        'partial' if report['finished'] else 'pending',
                        details=f"{report['counts']} | job={report['jobs']} | output={output}")
    return report


def wait_for_batches(output,client,*,max_inflight=4,poll_seconds=60,max_wait_seconds=None):
    """Keep submitting successive waves; stopping the kernel never cancels remote jobs."""
    if poll_seconds<15 or max_wait_seconds is not None and max_wait_seconds<0:
        raise ValueError('Usare polling >=15 secondi e durata non negativa')
    started=monotonic()
    with progress_operation('OpenAI Batch | monitoraggio e recupero') as progress:
        while True:
            report=advance_batches(output,client,max_inflight=max_inflight)
            logger.info('OpenAI Batch | %s | pagine=%s | job=%s',report['status'],report['counts'],report['jobs'])
            if report['finished'] or report['needs_attention']:
                progress.finish(status=report['status'],details=f"output={report['output']}")
                return report
            if max_wait_seconds is not None and monotonic()-started>=max_wait_seconds:
                progress.finish(status='pending',details='Job persistiti; riprendere la stessa cartella')
                return report
            progress.set_activity(f"attesa job remoti | {report['counts']} | prossimo controllo fra {poll_seconds}s")
            until=monotonic()+poll_seconds
            while monotonic()<until:
                sleep(min(15,until-monotonic()))
