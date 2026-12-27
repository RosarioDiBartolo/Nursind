"""Preregister independent full-page OCR trials without consulting predictions or gold."""
from collections import Counter
from pathlib import Path
from dataclasses import asdict, replace
import importlib.util
import json

from core.config import load_lot_config
from core.documents.ocr_options import OcrOptions
from core.documents.versioning import extraction_signature
from core.pipeline.fingerprints import code_digest, fingerprint, file_digest
from core.punch_coverage.benchmarks.coverage_acceptance import sealed, validate_seal
from core.punch_coverage.benchmarks.holdout import source_alias
from core.events.extraction.versioning import current_parser
from core.workspace.projection import POLICY

SCHEMA = 'nursind.full_page_ocr_pilot.v1'
SEED = '20261227-astra-full-ocr-ready-independent-v1'
BLOCKS = ('Blocco 1', 'Blocco 2-input')
PER_BLOCK = 8


def select_ready(manifest, excluded):
    """Fixed block quota, prefer distinct lots, tie-break by predeclared hash."""
    validate_seal(manifest)
    available = [r for r in manifest['records']
                 if r['arm'] == 'random_ready' and r['state'] == 'READY'
                 and r['source_digest'] not in excluded]
    selected = []
    docs, hashes, aliases = set(), set(), set()
    for block in BLOCKS:
        pools = [r for r in available if r['lot'].startswith(block + '/')]
        counts = Counter()
        for _ in range(PER_BLOCK):
            eligible = [r for r in pools if r['doc_key'] not in docs
                        and r['source_digest'] not in hashes
                        and (not source_alias(r['ref']) or source_alias(r['ref']) not in aliases)]
            if not eligible:
                raise ValueError('insufficient_independent_ready_sample')
            row = min(eligible, key=lambda r: (counts[r['lot']],
                      fingerprint([SEED, block, r['sample_id']])))
            docs.add(row['doc_key'])
            hashes.add(row['source_digest'])
            alias = source_alias(row['ref'])
            if alias:
                aliases.add(alias)
            counts[row['lot']] += 1
            selected.append(row)
    return selected


def options_for(runs, lot):
    """Use lot/block defaults, explicitly force local single-thread RapidOCR."""
    config = load_lot_config(runs / Path(lot).parent)
    step = config.step('extract_documents')
    options = replace(OcrOptions(**step.get('ocr', {})), enabled=True, engine='rapidocr',
                      fallback=False, gpu=False, threads=1, inter_op_threads=1)
    return options


def model_seals():
    spec = importlib.util.find_spec('rapidocr')
    if not spec or not spec.origin:
        raise ValueError('rapidocr_not_installed')
    base = Path(spec.origin).parent / 'models'
    result = {}
    for name in ('ch_PP-OCRv5_det_mobile.onnx', 'latin_PP-OCRv5_rec_mobile.onnx'):
        path = base / name
        if not path.is_file():
            raise ValueError('local_rapidocr_model_not_cached')
        result[name] = file_digest(path)
    return result


def producer(runs, rows):
    """Include actual parser/composition, OCR dependencies, local models and settings."""
    from types import SimpleNamespace
    from core.workspace.global_parser_replay import code_watch

    root = Path(__file__).resolve().parents[2]
    paths = [*map(Path, code_watch()), * (root / 'documents').glob('*.py'),
             * (root / 'punch_coverage' / 'benchmarks').glob('full_ocr_pilot*.py')]
    options = {}
    for lot in sorted({r['lot'] for r in rows}):
        opt = options_for(runs, lot)
        options[lot] = dict(options=asdict(opt), signature=extraction_signature(
            SimpleNamespace(ocr=opt, min_normal_score=None, min_score_delta=None)))
    return dict(parser=current_parser(), composition=POLICY, code=code_digest(set(paths)),
                models=model_seals(), settings=options)


def registration(manifest, excluded, producer_seal, rows):
    return sealed(dict(schema=SCHEMA, manifest_id=manifest['id'], revision=manifest['revision'],
                       seed=SEED, excluded_pdf_sha256=sorted(excluded), records=rows,
                       producer=producer_seal, scope='random READY; fixed 8 source clusters per block',
                       policy='forced local RapidOCR; only selected page changed; no publication',
                       screen_negative_policy='post-hoc bound visual journal only, not a selection filter'))
