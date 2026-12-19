"""Compare local OCR variants on a hash-bound Nursind benchmark dataset."""

import argparse
from datetime import datetime
import json
import logging
from pathlib import Path
import re
from statistics import median
from tempfile import TemporaryDirectory
from time import monotonic

from _bootstrap import bootstrap
bootstrap()

from core.drive.io_json import load_json, write_json
from core.drive.logging_utils import setup_logging
from core.pipeline.progress import progress_operation
from core.tools.ocr_benchmark_engines import rapid, rapidocr_engine, tesseract
from core.tools.ocr_benchmark_sources import BenchmarkSources

logger = logging.getLogger(__name__)


def benchmark(args):
    dataset = load_json(str(args.inputs))
    reference = load_json(str(args.reference)) if args.reference else {'labels': []}
    labels = {row['case_id']: row for row in reference['labels']}
    ids = set(args.case_id or ([] if args.all else dataset['smoke_test_case_ids']))
    cases = [c for c in dataset['cases'] if (args.all and not args.case_id) or c['case_id'] in ids]
    if not cases or ids - {c['case_id'] for c in cases}:
        raise ValueError('unknown or empty case selection')
    if any(not re.fullmatch(r'[0-9a-f]{64}', c['pdf_sha256']) or not isinstance(c['pdf_page'], int)
           or c['pdf_page'] < 1 for c in cases):
        raise ValueError('invalid page or source fingerprint')
    report_path = args.out or args.inputs.parent / f'ocr_results_{datetime.now():%Y%m%d_%H%M%S_%f}.json'
    report_path.parent.mkdir(parents=True, exist_ok=True)
    sources = BenchmarkSources(args.run, args.cache or args.inputs.parent / 'pdfs', offline=args.offline)
    report = {'status': 'running', 'scope': dataset['scope'], 'requested': len(cases), 'dpi': args.dpi,
              'tesseract_threads': 1, 'rapidocr_threads': args.threads,
              'accuracy': None, 'accuracy_note': 'Raw clock candidates are not events; no accuracy without independent labels.',
              'reference_labels_present': sum(labels.get(c['case_id'], {}).get('ground_truth') is not None for c in cases),
              'cases': [], 'report': str(report_path)}
    start = monotonic()
    engine = None
    rapid_failed = None
    with progress_operation(f'OCR benchmark | {dataset["scope"]}', total=len(cases)) as progress:
        for case in cases:
            cid = case['case_id']
            result = {'case_id': cid, 'lot': case['lot'], 'pdf_page': case['pdf_page'], 'pdf_sha256': case['pdf_sha256'],
                      'baseline_method': labels.get(cid, {}).get('baseline', {}).get('page_extraction_method'), 'engines': {}}
            progress.set_activity(f'acquire {cid}')
            with TemporaryDirectory(prefix='ocr-benchmark-', dir=report_path.parent) as temp:
                try:
                    source, result['source'] = sources.acquire(case, Path(temp))
                    import pdfplumber
                    with pdfplumber.open(source) as pdf:
                        page = pdf.pages[case['pdf_page']-1]
                        for name in ('baseline', 'adaptive', 'rapidocr'):
                            if name not in args.engines:
                                continue
                            progress.set_activity(f'{cid} | {name}')
                            try:
                                if name == 'rapidocr':
                                    if rapid_failed:
                                        raise RuntimeError('rapidocr_initialization_failed')
                                    if engine is None:
                                        try:
                                            init = monotonic()
                                            engine = rapidocr_engine(args.threads)
                                            report['rapidocr_init_seconds'] = round(monotonic()-init, 3)
                                        except Exception as exc:
                                            rapid_failed = type(exc).__name__
                                            raise
                                    value = rapid(page, engine, dpi=args.dpi,
                                                  rotation=result['engines'].get('adaptive', {}).get('rotation_ccw', 0))
                                else:
                                    value = tesseract(page, adaptive=(name == 'adaptive'), dpi=args.dpi)
                                result['engines'][name] = {'status': 'success', **value}
                            except Exception as exc:
                                result['engines'][name] = {'status': 'failed', 'error': type(exc).__name__}
                                logger.warning('%s | %s failed: %s', cid, name, type(exc).__name__)
                    result['status'] = 'success' if all(x['status'] == 'success' for x in result['engines'].values()) else 'partial'
                except Exception as exc:
                    result.update(status='inaccessible' if isinstance(exc, FileNotFoundError) else 'failed', error=type(exc).__name__)
                    if str(exc) == 'source_sha256_mismatch':
                        result['error'] = 'source_sha256_mismatch'
                    if result['status'] == 'inaccessible':
                        logger.debug('%s | verified source not locally available', cid)
                    else:
                        logger.warning('%s | source unavailable or invalid: %s', cid, result['error'])
            report['cases'].append(result)
            progress.advance()
            write_json(str(report_path), report)
            if result['engines']:
                logger.info('%s | %s | %s', cid, result['status'], ', '.join(f'{k}={v.get("seconds", "failed")}s' for k,v in result['engines'].items()))
        report['successful'] = sum(r['status'] == 'success' for r in report['cases'])
        report['failed_or_partial'] = len(cases) - report['successful']
        report['inaccessible'] = sum(r['status'] == 'inaccessible' for r in report['cases'])
        report['status'] = 'success' if not report['failed_or_partial'] else ('partial' if any(r['engines'] for r in report['cases']) else 'failed')
        report['duration_seconds'] = round(monotonic()-start, 3)
        report['engines'] = {}
        for name in args.engines:
            successes = [r['engines'][name] for r in report['cases'] if r['engines'].get(name, {}).get('status') == 'success']
            report['engines'][name] = {'successes': len(successes), 'failed_or_missing': len(cases)-len(successes),
                                       'median_seconds': median([v['seconds'] for v in successes]) if successes else None,
                                       'raw_clock_candidates': sum(len(v['clock_candidates']) for v in successes)}
        write_json(str(report_path), report)
        progress.finish(status=report['status'], details=f"success={report['successful']} inaccessible={report['inaccessible']} missing/failed={report['failed_or_partial']} report={report_path}")
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run', type=Path, required=True)
    parser.add_argument('--inputs', type=Path, required=True)
    parser.add_argument('--reference', type=Path)
    parser.add_argument('--cache', type=Path, help='Directory of exact PDFs named by SHA-256')
    parser.add_argument('--out', type=Path)
    parser.add_argument('--all', action='store_true', help='Run all cases, not only the smoke test')
    parser.add_argument('--case-id', action='append')
    parser.add_argument('--offline', action='store_true')
    parser.add_argument('--engines', nargs='+', choices=('baseline', 'adaptive', 'rapidocr'), default=['baseline', 'adaptive', 'rapidocr'])
    parser.add_argument('--dpi', type=int, default=300)
    parser.add_argument('--threads', type=int, default=4)
    parser.add_argument('--verbose', action='store_true')
    parser.add_argument('--json', action='store_true')
    args = parser.parse_args(argv)
    if not 72 <= args.dpi <= 600 or args.threads < 1:
        parser.error('invalid DPI or thread count')
    setup_logging(args.verbose)
    try:
        result = benchmark(args)
    except (ValueError, KeyError, OSError) as exc:
        logger.error('Benchmark failed: %s', type(exc).__name__)
        return 1
    if args.json:
        print(json.dumps(result, ensure_ascii=False))
    else:
        print(f"{result['status']} | {result['successful']}/{result['requested']} pages | report: {result['report']}")
        for name, item in result['engines'].items():
            print(f"{name}: {item['successes']} pages, median {item['median_seconds']}s, {item['raw_clock_candidates']} raw clocks")
    return 0 if result['status'] == 'success' else 2 if result['status'] == 'partial' else 1


if __name__ == '__main__':
    raise SystemExit(main())
