"""Select hash-bound cases from published Parsed snapshots and freeze full documents."""
from collections import Counter, defaultdict, deque
from pathlib import Path
from random import Random
from tempfile import TemporaryDirectory
import logging
import json

from core.drive.io_json import load_json, write_json
from core.drive.text_extraction_csv import find_text_extraction_csvs, read_text_extraction_rows, resolve_doc_json_path
from core.integration.review import select_lots
from core.pipeline.fingerprints import file_digest, fingerprint
from core.pipeline.progress import progress_operation
from core.semantic.publication import manifest
from core.semantic.page_state import PENDING
from core.semantic.run_diagnostic_data import GenerationFiles
from core.tools.benchmark_storage import freeze, location, reserve, seal
from core.tools.ocr_benchmark_sources import BenchmarkSources, PdfSourceError

logger = logging.getLogger(__name__)
SCHEMA = 'nursind.benchmark.dataset.v1'
REFERENCE = 'nursind.benchmark.reference.v1'
ERRORS = (OSError, ValueError, KeyError, TypeError, RuntimeError)


def _matches_metadata(page, *, states=(), parsers=(), kinds=(), gap_types=()):
    return ((not states or page['state'] in states or page['documentary_state'] in states)
            and (not parsers or page['parser'] in parsers)
            and (not kinds or page['kind'] in kinds)
            and (not gap_types or set(page.get('gap_types') or ()).intersection(gap_types)))


def _population(runs, lots, progress, *, gap_types=(), methods=(), states=(), parsers=(), kinds=()):
    groups, problems = {}, []
    found_lots = set()
    for run in sorted(set(Path(r).resolve() for r in runs)):
        roots = select_lots(run)
        for lot, root in roots.items():
            if lots and lot not in lots:
                continue
            found_lots.add(lot)
            progress.set_activity(f'{run.name}/{lot}')
            if not root.is_dir() and (root.parent/'mapping').is_dir():
                logger.info('Benchmark scope | %s/%s | skipped: census/mapping only', run.name, lot)
                progress.advance()
                continue
            try:
                info = manifest(root, 'parsed')
                rows = read_text_extraction_rows(find_text_extraction_csvs(root/'documents'), hydrate_text=False)
                lookup = {r['file_id']: r for r in rows}
                if len(lookup) != len(rows):
                    raise ValueError('Duplicate document manifest identity')
                files = GenerationFiles(root, 'parsed', info['generation'])
                local = defaultdict(list)
                paths = {}
                gaps = defaultdict(set)
                if gap_types:
                    with files.checked('gap_report.jsonl').open(encoding='utf-8') as stream:
                        for line in stream:
                            gap = json.loads(line)
                            if gap['status'] in PENDING:
                                gaps[gap['page_ref']].add(gap['type'])
                for page in files.rows('pages.csv', ('page_ref','source_file_id','source_doc_json','page_no','quality_state','parser_id','page_kind')):
                    row = lookup.get(page['source_file_id'])
                    if row is None:
                        continue
                    # Path.resolve is expensive on Windows. Validate once per source,
                    # not once for every page, and reuse the canonical result below.
                    file_id = row['file_id']
                    if file_id not in paths:
                        paths[file_id] = resolve_doc_json_path(root/'documents', row['doc_json'])
                    path = paths[file_id]
                    if path is None or path.name != Path(page['source_doc_json']).name:
                        continue
                    key = (str(run), lot, row['file_id'])
                    number = int(page['page_no'])
                    local[key].append(dict(page_no=number, state=page['quality_state'],
                        documentary_state=page.get('documentary_state') or page['quality_state'],
                        parser=page['parser_id'], kind=page['page_kind'], gap_types=sorted(gaps[page['page_ref']]) if gap_types else None))
                if not local:
                    raise ValueError('No matched Parsed/Documents pages')
                lot_groups = {}
                with progress_operation(f'Benchmark | {run.name}/{lot} | document metadata', total=len(local)) as metadata:
                    matched = 0
                    for key, pages in local.items():
                        if len({p['page_no'] for p in pages}) != len(pages):
                            raise ValueError('Duplicate page identity')
                        if not any(_matches_metadata(p, states=states, parsers=parsers, kinds=kinds, gap_types=gap_types) for p in pages):
                            metadata.advance()
                            continue
                        if methods:
                            metadata.set_activity(f'document={fingerprint(key)[:12]}')
                            extracted=load_json(str(paths[key[2]]))['extraction'].get('pages',[])
                            by_page={int(p['page_no']):p.get('method') for p in extracted}
                            for page in pages:
                                page['method']=by_page.get(page['page_no'])
                            if not any(p['method'] in methods for p in pages):
                                metadata.advance()
                                continue
                        lot_groups[key] = dict(row=lookup[key[2]], root=root, generation=info['generation'], pages=pages)
                        matched += 1
                        metadata.advance()
                    metadata.finish(details=f'documents={len(local)} eligible_documents={matched} skipped={len(local)-matched}')
                groups.update(lot_groups)
            except ERRORS as exc:
                missing = not (root/'parsed/run_manifest.json').is_file()
                reason = 'missing_parsed_manifest' if missing else type(exc).__name__
                logger.warning('Benchmark scope | %s/%s | %s', run.name, lot, reason)
                problems.append(dict(run=str(run), lot=lot, error=reason))
            finally:
                progress.advance()
    if set(lots)-found_lots:
        raise ValueError('One or more requested lots are unknown')
    return groups, problems


def choose(groups, *, count, unit, strategy, seed, states=(), parsers=(), kinds=(), gap_types=(), methods=()):
    """Stable random or round-robin strata; targeted uses explicit filters."""
    rng = Random(seed)
    candidates = []
    for key, group in sorted(groups.items()):
        pages = sorted(group['pages'], key=lambda p:p['page_no'])
        eligible = [p for p in pages if _matches_metadata(p, states=states, parsers=parsers, kinds=kinds, gap_types=gap_types)
                    and (not methods or p.get('method') in methods)]
        for page in eligible if unit == 'pages' else eligible[:1]:
            candidates.append((key, page))
    if strategy == 'targeted' and not (states or parsers or kinds or gap_types or methods):
        raise ValueError('Targeted sampling needs at least one filter')
    if count > len(candidates):
        raise ValueError(f'Only {len(candidates)} eligible {unit}; requested {count}')
    rng.shuffle(candidates)
    if strategy == 'stratified':
        buckets = defaultdict(deque)
        for key, page in candidates:
            buckets[(*key[:2], page['state'], page['parser'], page['kind'])].append((key,page))
        order = sorted(buckets)
        rng.shuffle(order)
        candidates = []
        while order and len(candidates) < count:
            for stratum in order:
                candidates.append(buckets[stratum].popleft())
            order = [s for s in order if buckets[s]]
    selected = defaultdict(list)
    for key, page in candidates[:count]:
        selected[key].extend([page] if unit == 'pages' else groups[key]['pages'])
    return selected, sum(len(v) for v in selected.values())


def _freeze_document(dataset, key, group, pages, sources, with_pdf):
    run, lot, file_id = key
    ident = fingerprint(key)
    path = resolve_doc_json_path(group['root']/'documents', group['row']['doc_json'])
    layout_hash = file_digest(path)
    rel = f'inputs/{ident}.json'
    freeze(path, dataset/rel, layout_hash)
    payload = load_json(str(dataset/rel))
    digest = payload.get('extraction', {}).get('source_sha256')
    if payload.get('source', {}).get('file_id', file_id) != file_id or not isinstance(digest,str) or len(digest)!=64 or any(c not in '0123456789abcdef' for c in digest):
        raise ValueError('Missing verified source identity')
    available = {int(p['page_no']) for p in payload.get('layout', {}).get('pages', [])}
    if not {p['page_no'] for p in pages} <= available:
        raise ValueError('Selected pages no longer present in frozen extraction')
    case_prefix = fingerprint([ident, digest])
    methods = {int(p['page_no']):p.get('method') for p in payload['extraction'].get('pages', [])}
    item = dict(id=ident, run=run, lot=lot, generation=group['generation'], row=group['row'],
                source_sha256=digest, layout=rel, layout_sha256=layout_hash,
                pages=[dict(p, method=methods.get(p['page_no']), case_id=f'{case_prefix}:p{p["page_no"]}') for p in sorted(pages,key=lambda p:p['page_no'])])
    if with_pdf:
        source = payload['source']
        pdf = f'pdfs/{digest}.pdf'
        target = dataset/pdf
        if not target.is_file() or file_digest(target)!=digest:
            if source.get('local') or source.get('source_kind')=='local_pdf':
                original = Path(source['drive_path'])
                if not original.is_file():
                    raise PdfSourceError('local_pdf_missing', 'Original local PDF is missing')
                freeze(original, target, digest)
            else:
                case = dict(pdf_sha256=digest, drive_file_id=source.get('google_drive_file_id') or source.get('archive_file_id') or file_id,
                            archive_member_path=source.get('archive_member_path'), lot=lot)
                with TemporaryDirectory(dir=dataset) as scratch:
                    original, _ = sources.acquire(case, Path(scratch))
                    freeze(original,target,digest)
        item['pdf'] = pdf
    return item


def sample(root, name, runs, *, count, unit='pages', strategy='stratified', seed=42,
           lots=(), states=(), parsers=(), kinds=(), gap_types=(), methods=(), with_pdf=False, offline=False):
    dataset = location(root,'datasets',name)
    if dataset.exists():
        raise ValueError('Dataset already exists; choose a new name')
    if count < 1:
        raise ValueError('Sample size must be positive')
    if any(dataset.is_relative_to(Path(run).resolve()) for run in runs):
        raise ValueError('Benchmark storage must be outside every source run')
    with progress_operation(f'Benchmark sample | {name}') as progress:
        groups, errors = _population(runs,lots,progress,gap_types=gap_types,methods=methods,states=states,parsers=parsers,kinds=kinds)
        selected, requested_pages = choose(groups,count=count,unit=unit,strategy=strategy,seed=seed,states=states,parsers=parsers,kinds=kinds,gap_types=gap_types,methods=methods)
        reserve(dataset)
        progress.phase('Benchmark | freeze documents', total=len(selected))
        docs = []
        sources = {}
        freeze_errors = Counter()
        for key, pages in sorted(selected.items()):
            progress.set_activity(f'{key[1]} | {fingerprint(key)[:12]}')
            try:
                if key[0] not in sources:
                    sources[key[0]] = BenchmarkSources(key[0],dataset/'pdfs',offline=offline)
                docs.append(_freeze_document(dataset,key,groups[key],pages,sources[key[0]],with_pdf))
            except ERRORS as exc:
                reason = exc.code if isinstance(exc, PdfSourceError) else 'source_sha256_mismatch' if str(exc) == 'source_sha256_mismatch' else type(exc).__name__
                errors.append(dict(document=fingerprint(key),lot=key[1],error=reason))
                freeze_errors[reason] += 1
                if freeze_errors[reason] == 1:
                    hint = str(exc) if isinstance(exc, PdfSourceError) else 'Original PDF hash differs from the frozen source' if reason == 'source_sha256_mismatch' else reason
                    logger.warning('Benchmark freeze | %s | document=%s | %s (further occurrences aggregated)', reason, fingerprint(key)[:12], hint)
                # Only discard copies produced by this failed attempt; never source inputs.
                (dataset/'inputs'/f'{fingerprint(key)}.json').unlink(missing_ok=True)
            finally:
                progress.advance()
        cases = [p for doc in docs for p in doc['pages']]
        if freeze_errors:
            logger.warning('Benchmark freeze | error summary: %s', ', '.join(f'{reason}={count}' for reason,count in sorted(freeze_errors.items())))
        status = 'partial' if docs and errors else 'failed' if not docs else 'success'
        payload = dict(schema=SCHEMA,name=name,status=status,requested_pages=requested_pages,
            pages=len(cases),documents=docs,selection=dict(unit=unit,count=count,strategy=strategy,seed=seed,lots=list(lots),
            states=list(states),parsers=list(parsers),kinds=list(kinds),gap_types=list(gap_types),methods=list(methods),pdf=with_pdf),errors=errors)
        write_json(str(dataset/'reference.json'),dict(schema=REFERENCE,dataset=fingerprint(payload),
            labels={p['case_id']:dict(events=None,clocks=None) for p in cases}))
        seal(dataset/'manifest.json',payload)
        progress.finish(status=status,details=f'pages={len(cases)}/{requested_pages} documents={len(docs)} errors={len(errors)} report={dataset / "manifest.json"}')
    return dict(status=status,pages=len(cases),documents=len(docs),errors=len(errors),report=str(dataset/'manifest.json'))
