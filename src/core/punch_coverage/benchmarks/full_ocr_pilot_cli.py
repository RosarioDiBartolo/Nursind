"""Preregister and execute a bounded isolated full-page OCR pilot."""
import argparse
from collections import Counter
import json
import logging
from pathlib import Path
from time import monotonic

from core.drive.fs_utils import atomic_output
from core.drive.logging_utils import setup_logging
from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation, compact_progress
from core.events.extraction.versioning import new_run, current_parser
from core.punch_coverage.benchmarks.coverage_acceptance import sealed, validate_seal
from core.punch_coverage.benchmarks.full_ocr_pilot_plan import (
    SCHEMA, BLOCKS, PER_BLOCK, select_ready, producer, registration,
)
from core.punch_coverage.benchmarks.full_ocr_pilot_trial import (
    load_bound, fresh_layout, simulate_pair,
)
from core.workspace.global_parser_replay import need, revision, ro, code_watch
from contextlib import closing

logger = logging.getLogger(__name__)


def read(path):
    result = json.loads(path.read_bytes())
    validate_seal(result)
    return result


def write(path, value):
    """Atomic isolated checkpoint, never overwrite a prior immutable receipt."""
    need(not path.exists(), 'checkpoint_already_exists')
    with atomic_output(path, 'w', encoding='utf-8') as stream:
        json.dump(sealed(value), stream, ensure_ascii=False, indent=2)
    return read(path)


def safe_output(workspace, out):
    root, dest = (workspace.parent / 'diagnostics').resolve(), out.resolve()
    need(dest.is_relative_to(root) and dest != root, 'require_isolated_diagnostics_output')
    return dest


def prepare(workspace, manifest_path, out, excluded):
    out = safe_output(workspace, out)
    manifest = read(manifest_path)
    rows = select_ready(manifest, excluded)
    with progress_operation('Full OCR pilot | preregistration', total=len(rows)) as op:
        config = producer(workspace.parent, rows)
        bound = []
        for r in rows:
            op.set_activity(r['sample_id'] + ' | verify frozen inputs')
            try:
                snapshot = load_bound(workspace, r, manifest['revision'])
                bound.append(dict(r, binding=snapshot['binding'], preflight='BOUND'))
            except Exception as exc:
                logger.warning('Pilot preflight HOLD | %s | %s', r['sample_id'], type(exc).__name__)
                bound.append(dict(r, preflight='HOLD', error_type=type(exc).__name__))
            op.advance()
        with closing(ro(workspace)) as db:
            need(revision(db) == manifest['revision'], 'workspace_revision_changed')
        plan = registration(manifest, excluded, config, bound)
        plan['parser_run'] = new_run({'max_unmatched_examples_per_file': 0})
        plan.pop('id')
        result = write(out / 'plan.json', plan)
        counts = Counter(r['preflight'] for r in bound)
        op.finish(status='success' if not counts['HOLD'] else 'partial', details=str(dict(counts)))
    return result


def run_pilot(workspace, out, max_new=None):
    out = safe_output(workspace, out)
    plan = read(out / 'plan.json')
    need(plan['schema'] == SCHEMA and len(plan['records']) == PER_BLOCK * len(BLOCKS),
         'pilot_plan_schema_or_size')
    rows = plan['records']
    need(producer(workspace.parent, rows) == plan['producer'], 'pilot_producer_changed')
    watch = code_watch()
    counts = Counter()
    results = []
    new = 0
    started = monotonic()
    with progress_operation('Full OCR pilot | paired trials', total=len(rows)) as op:
        for r in rows:
            sid = r['sample_id']
            receipt_path = out / 'receipts' / (sid + '.json')
            layout_path = out / 'layouts' / (sid + '.json')
            op.set_activity(sid + ' | verify or restore checkpoint')
            if receipt_path.exists():
                result = read(receipt_path)
                need(result['plan_id'] == plan['id'] and result['sample_id'] == sid,
                     'receipt_identity_changed')
                counts['reused_receipts'] += 1
            elif max_new is not None and new >= max_new:
                counts['pending'] += 1
                continue
            else:
                new += 1
                phase = 'preflight'
                result = dict(plan_id=plan['id'], sample_id=sid, publication='PROPOSAL_ONLY',
                              source_digest=r['source_digest'], page_no=r['page_no'],
                              status='HOLD', layout_revision=r['layout_revision'])
                try:
                    need(r['preflight'] == 'BOUND', 'preregistered_hold')
                    snapshot = load_bound(workspace, r, plan['revision'])
                    need(snapshot['binding'] == r['binding'], 'input_binding_changed')
                    need(code_watch(watch) == watch, 'parser_producer_changed')
                    phase = 'local_ocr'
                    if layout_path.exists():
                        record = read(layout_path)
                        need(record['plan_id'] == plan['id'] and record['sample_id'] == sid
                             and record['binding'] == r['binding'], 'layout_checkpoint_changed')
                        counts['reused_ocr_layouts'] += 1
                    else:
                        op.set_activity(sid + ' | waiting for local full-page OCR')
                        with compact_progress():
                            layout, profile = fresh_layout(snapshot, r, plan['producer']['settings'][r['lot']]['options'])
                        record = write(layout_path, dict(plan_id=plan['id'], sample_id=sid,
                                        binding=r['binding'], layout=layout, profile=profile))
                        counts['new_ocr_pages'] += 1
                    phase = 'paired_parse'
                    op.set_activity(sid + ' | frozen vs fresh parser and overlay simulation')
                    with compact_progress():
                        pair = simulate_pair(snapshot, r, record['layout'], plan['parser_run'])
                    need(load_bound(workspace, r, plan['revision'])['binding'] == r['binding'],
                         'input_changed_during_trial')
                    need(current_parser() == plan['producer']['parser'] and code_watch(watch) == watch,
                         'producer_changed_during_trial')
                    result.update(status='COMPLETE', layout_receipt_id=record['id'], pair=pair)
                except KeyboardInterrupt:
                    op.finish(status='cancelled', details=str(dict(counts)))
                    raise
                except Exception as exc:
                    logger.warning('Pilot case HOLD | %s | %s | %s', sid, phase, type(exc).__name__)
                    result.update(error_type=type(exc).__name__, phase=phase)
                result = write(receipt_path, result)
            counts[result['status']] += 1
            results.append(result)
            op.advance()
        with closing(ro(workspace)) as db:
            need(revision(db) == plan['revision'], 'workspace_revision_changed')
        need(producer(workspace.parent, rows) == plan['producer'], 'pilot_producer_changed')
        deltas = Counter()
        for result in results:
            if result['status'] != 'COMPLETE':
                continue
            pair = result['pair']
            for name in ('raw_delta', 'effective_delta'):
                for key in ('added_occurrences', 'removed_occurrences'):
                    deltas[name + '_' + key] += pair[name][key]
                deltas[name + '_semantic_changed_ids'] += len(pair[name]['semantic_changed_ids'])
            deltas['pages_with_other_page_changes'] += bool(pair['other_page_changes'])
            deltas['pages_fresh_missing_protected'] += bool(pair['fresh_parser']['protected']['missing'])
            deltas['pages_fresh_changed_protected'] += bool(pair['fresh_parser']['protected']['changed'])
        status = 'COMPLETE' if counts['COMPLETE'] == len(rows) else 'PARTIAL'
        summary = sealed(dict(schema=SCHEMA, plan_id=plan['id'], status=status,
                              expected=len(rows), counts=dict(counts), deltas=dict(deltas),
                              elapsed_seconds=round(monotonic()-started, 2),
                              publication='PROPOSAL_ONLY', gold_evaluation='NOT_RUN',
                              screen_negative_analysis='DEFERRED_UNTIL_COMPLETE_BOUND_VISUAL_JOURNAL'))
        with atomic_output(out / 'summary.json', 'w', encoding='utf-8') as f:
            json.dump(summary, f, ensure_ascii=False, indent=2)
        op.finish(status='success' if status == 'COMPLETE' else 'partial', details=str(dict(counts)))
    return summary


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--workspace', type=Path, default=Path('runs/.workspace.sqlite'))
    parser.add_argument('--out', type=Path, required=True)
    parser.add_argument('--verbose', action='store_true')
    parser.add_argument('--json', action='store_true')
    sub = parser.add_subparsers(dest='command', required=True)
    prep = sub.add_parser('prepare')
    prep.add_argument('--manifest', type=Path, required=True)
    prep.add_argument('--exclude-source', action='append', required=True)
    execute = sub.add_parser('run')
    execute.add_argument('--max-new', type=int)
    args = parser.parse_args(argv)
    setup_logging(verbose=args.verbose)
    if args.command == 'prepare':
        result = prepare(args.workspace.resolve(), args.manifest, args.out, set(args.exclude_source))
        counts = Counter(r['preflight'] for r in result['records'])
        print(json.dumps(result, ensure_ascii=False) if args.json else
              f"Preregistered {len(result['records'])} pages | {dict(counts)} | {args.out / 'plan.json'}")
        return int(bool(counts['HOLD']))
    if args.max_new is not None and args.max_new <= 0:
        parser.error('--max-new must be positive')
    result = run_pilot(args.workspace.resolve(), args.out, args.max_new)
    print(json.dumps(result, ensure_ascii=False) if args.json else
          f"Full OCR pilot {result['status']} | {result['counts']} | {args.out / 'summary.json'}")
    return int(result['status'] != 'COMPLETE')


if __name__ == '__main__':
    raise SystemExit(main())
