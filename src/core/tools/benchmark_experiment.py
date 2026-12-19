"""Execute real extraction and semantic parser services on frozen inputs only."""
from collections import Counter
from dataclasses import asdict
from pathlib import Path
from subprocess import CalledProcessError, TimeoutExpired, run as command
from time import monotonic
from types import SimpleNamespace
import logging

from core.documents.ocr_options import OcrOptions, log_runtime_budget
from core.documents.versioning import extraction_signature
from core.drive.io_json import load_json, write_json
from core.events.extraction.service import process_many_text_rows
from core.events.extraction.versioning import current_parser
from core.pipeline.progress import progress_operation
from core.semantic.models import event_pairing_status
from core.semantic.page_state import PENDING
from core.semantic.parsing import publish_from_directory
from core.semantic.publication import read_documents
from core.tools.benchmark_dataset import SCHEMA as DATASET, ERRORS
from core.tools.benchmark_extraction import extract_frozen_documents
from core.documents.ocr_metrics import ResourceSampler, summarize_profiles
from core.tools.benchmark_storage import checked, location, receipt, reserve, seal
from core.tools.ocr_benchmark_engines import _candidates

logger = logging.getLogger(__name__)
SCHEMA = 'nursind.benchmark.experiment.v1'
COMPONENTS = ('ocr','parser','end-to-end')


def _git():
    cwd = Path(__file__).resolve().parents[3]
    def call(*args):
        try:
            result = command(['git',*args],cwd=cwd,capture_output=True,text=True,timeout=10,check=True)
            return result.stdout.strip()
        except (OSError, CalledProcessError, TimeoutExpired):
            return None
    commit = call('rev-parse','HEAD')
    dirty = call('status','--porcelain','--ignore-submodules=all')
    return dict(commit=commit, dirty=None if dirty is None else bool(dirty))


def _parse(folder, payload, row):
    docs = folder/'documents'
    dest = docs/'docs'/'input.json'
    write_json(str(dest),payload)
    work = folder/'events'
    report = process_many_text_rows([dict(row,doc_json='docs/input.json')],input_dir=str(docs),output_dir=str(work),
                                    out_name='events.csv',pages_name='pages.csv')
    # Same publication and gap derivation as Parse Documents; no Workspace sync.
    if report['stats']['files_error']:
        raise ValueError('Parser document failed')
    with progress_operation('Benchmark | semantic publication'):
        info = publish_from_directory(folder,work)
        result = list(read_documents(folder,'parsed',info))
    return {int(p['page_record']['page_no']):p for d in result for p in d['pages']}


def _page_result(page, meta, semantic, component):
    if meta.get('error') or (semantic is not None and semantic['quality']['functional_state']=='BLOCKED'):
        return dict(status='failed',error='ExtractionOrParserError')
    record = dict(status='success')
    if component != 'parser':
        clocks = [c['time'] for word in page.get('words', [])
                  for c in _candidates(word['text'],None,word.get('confidence') or 0)]
        record.update(clocks=clocks,tokens=len(page.get('words',[])),ocr_method=meta.get('method'),
                      engine=meta.get('ocr_engine'),fallback=bool(meta.get('ocr_fallback')))
    if component != 'ocr':
        if semantic is None:
            return dict(status='failed',error='MissingParsedPage')
        record.update(events=[{'timestamp':e['value']['event_ts'][:16].replace('T',' '),'direction':e['value']['event_kind']}
                              for e in semantic['entities'] if e['type']=='event' and event_pairing_status(e)=='READY'],
                      state=semantic['quality']['functional_state'], documentary_state=semantic['quality']['documentary_state'],
                      gaps=dict(Counter(g['type'] for g in semantic['gaps'] if g['status'] in PENDING)))
    return record


def _execute_doc(dataset, folder, doc, component, extracted=None):
    if component == 'parser':
        payload = load_json(str(checked(dataset,doc['layout'],doc['layout_sha256'])))
    else:
        payload = load_json(extracted['path'])
    elapsed = {}
    folder.mkdir(parents=True,exist_ok=True)
    semantics = {}
    if component != 'ocr':
        start = monotonic()
        semantics = _parse(folder,payload,doc['row'])
        elapsed['parse_documents'] = round(monotonic()-start,6)
        elapsed['parser_pages'] = len(payload['layout']['pages'])
    layouts = {int(p['page_no']):p for p in payload['layout']['pages']}
    metadata = {int(p['page_no']):p for p in payload['extraction'].get('pages',[])}
    cases = {}
    for case in doc['pages']:
        number = case['page_no']
        cases[case['case_id']] = (_page_result(layouts[number],metadata.get(number,{}),semantics.get(number),component)
                                  if number in layouts else dict(status='failed',error='MissingLayoutPage'))
    return cases, elapsed


def experiment(root, dataset_name, name, component, *, options=None, workers=1, batch_size=16, threshold=32):
    dataset = location(root,'datasets',dataset_name)
    data = receipt(dataset/'manifest.json',DATASET)
    if not data['documents'] or component not in COMPONENTS:
        raise ValueError('Empty dataset or unknown component')
    if component != 'parser' and not all('pdf' in d for d in data['documents']):
        raise ValueError('This dataset has no frozen PDF inputs; sample with --pdf')
    if any(type(n) is not int or n < 1 for n in (workers,batch_size,threshold)):
        raise ValueError('Worker count and page range settings must be positive integers')
    if workers > 32:
        raise ValueError('At most 32 extraction workers are supported')
    options = options or OcrOptions(enabled=True,fallback=False)
    if component != 'parser' and not options.enabled:
        raise ValueError('OCR experiment requires enabled OCR')
    folder = reserve(location(root,'experiments',dataset_name,name))
    unit = data.get('selection',{}).get('unit','pages')
    if unit not in ('pages','documents'):
        raise ValueError('Invalid benchmark selection unit')
    pages_selected = sum(len(d['pages']) for d in data['documents'])
    logger.info('Benchmark scope | component=%s unit=%s documents=%s evaluation_pages=%s | parser uses frozen full-document context if requested',
                component,unit,len(data['documents']),pages_selected)
    runtime = log_runtime_budget(options,workers) if component != 'parser' else None
    with progress_operation(f'Benchmark run | {dataset_name}/{name} | {component}',total=len(data['documents'])) as progress:
        versions = dict(git=_git(), parser=current_parser() if component!='ocr' else None)
        if component != 'parser':
            versions['extraction_signature'] = extraction_signature(SimpleNamespace(ocr=options,min_normal_score=.72,min_score_delta=.08))
        cases, timings, extracted = {}, {}, {}
        extract_wall = 0.
        start = monotonic()
        with ResourceSampler() as resources:
            if component != 'parser':
                phase = monotonic()
                extracted = extract_frozen_documents(dataset,folder,data['documents'],options,workers=workers,
                                                     batch_size=batch_size,threshold=threshold,unit=unit)
                extract_wall = monotonic()-phase
            for doc in data['documents']:
                ident=doc['id']
                progress.set_activity(f'{doc["lot"]} | {ident[:12]}')
                extraction=extracted.get(ident)
                try:
                    if extraction and 'error' in extraction:
                        raise ValueError(extraction['error'])
                    with progress_operation(f'Benchmark document | {ident[:12]}'):
                        results, duration = _execute_doc(dataset,folder/'documents'/ident,doc,component,extraction)
                    cases.update(results)
                    timings[ident]=duration
                    if extraction:
                        timings[ident]['extract_worker_seconds']=extraction['worker_seconds']
                except ERRORS as exc:
                    logger.warning('Benchmark document=%s | %s',ident[:12],type(exc).__name__)
                    error=extraction['error'] if extraction and 'error' in extraction else type(exc).__name__
                    cases.update({p['case_id']:dict(status='failed',error=error) for p in doc['pages']})
                finally:
                    progress.advance()
        wall = monotonic()-start
        profiles = {ident: {str(n): page for n,page in result.get('profiles',{}).items()} for ident,result in extracted.items()}
        profile_summary = summarize_profiles((p for pages in profiles.values() for p in pages.values()), wall_seconds=extract_wall if component != "parser" else None)
        success = sum(c['status']=='success' for c in cases.values())
        page_errors = sum(r.get('page_errors',0) for r in extracted.values())
        context_errors = sum(r.get('context_errors',0) for r in extracted.values())
        failed_ranges = sum(r.get('failed_ranges',0) for r in extracted.values())
        status = 'success' if success==len(cases) and data['status']=='success' and not page_errors and not failed_ranges else 'partial' if success else 'failed'
        execution = dict(workers=workers,page_batch_size=batch_size,page_parallel_threshold=threshold,
                         ocr_runtime=runtime,
                         wall_seconds=wall,extract_wall_seconds=extract_wall,resources=resources.summary(),
                         pages_extracted=sum(r.get('pages_executed',0) for r in extracted.values()),
                         extracted_pages_per_minute=sum(r.get('pages_executed',0) for r in extracted.values())*60/extract_wall if extract_wall else None,
                         documents_selected=len(data['documents']),pages_selected=pages_selected,
                         pages_completed=success,pages_failed=len(cases)-success,
                         pages_planned=sum(r.get('pages',0) for r in extracted.values()),
                         pages_frozen_context=sum(r.get('context_pages',0) for r in extracted.values()),
                         parser_pages=sum(t.get('parser_pages',0) for t in timings.values()),
                         tasks_planned=sum(r.get('tasks_planned',0) for r in extracted.values()),
                         tasks_completed=sum(r.get('tasks_completed',0) for r in extracted.values()),
                         extraction_scope=('whole_frozen_documents' if unit=='documents' else 'selected_pages') if component != 'parser' else 'frozen_layouts',
                         parser_scope='full_document_context' if component != 'ocr' else 'none',
                         page_errors=page_errors, frozen_context_errors=context_errors, failed_ranges=failed_ranges,
                         ocr_calls=profile_summary['ocr_calls'],
                         worker_pids=sorted({pid for r in extracted.values() for pid in r.get('worker_pids',[])}))
        seal(folder/'result.json',dict(schema=SCHEMA,dataset=data['identity'],component=component,name=name,
            status=status,versions=versions,ocr=asdict(options) if component!='parser' else None,cases=cases,
            timings=timings,execution=execution,ocr_profile=profile_summary,ocr_profiles=profiles,
            successful=success,failed=len(cases)-success))
        progress.finish(status=status,details=f'pages={success}/{len(cases)} failed={len(cases)-success} wall={wall:.1f}s report={folder / "result.json"}')
    return dict(status=status,pages=len(cases),successful=success,failed=len(cases)-success,report=str(folder/'result.json'))
