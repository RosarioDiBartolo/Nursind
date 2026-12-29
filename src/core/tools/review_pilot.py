"""Prepare a local draft of a two-block review from frozen, sealed evidence only."""
import argparse
from collections import Counter
import gzip
import json
import logging
from pathlib import Path
import sqlite3
import tempfile

from core.drive.logging_utils import setup_logging
from core.pipeline.fingerprints import file_digest, fingerprint
from core.pipeline.progress import progress_operation
from core.tools.review_pilot_archive import supplement
from core.tools.review_pilot_preflight import save_report, verify_sources
from core.tools.review_pilot_bindings import reconcile
from core.tools.review_pilot_inputs import collect, exclusions, read
from core.tools.review_pilot_selection import QUOTAS, density, physical_groups, select

logger = logging.getLogger(__name__)


def inputs(manifest):
    paths = {k:Path(v['path']) for k,v in manifest['files'].items()}
    for key, path in paths.items():
        spec = manifest['files'][key]
        if key == 'snapshot':
            if (path.stat().st_size, path.stat().st_mtime_ns) != (spec['size'],spec['modified_ns']):
                raise ValueError('snapshot_stamp_changed')
        elif key == 'geometry' and (not path.is_file() or file_digest(path) != spec['sha256']):
            archive = path.parent/'.geometry-gaps-history'/f"rev{manifest['revision']}-{spec['sha256']}.sqlite"
            if file_digest(archive) != spec['sha256']:
                raise ValueError('geometry_archive_digest_changed')
            paths[key] = archive
        elif key != 'geometry' and file_digest(path) != spec['sha256']:
            raise ValueError('review_input_digest_changed')
    return paths


def publish(out, groups, pilot, sample, report, progress, archive, sources):
    if out.exists():
        raise FileExistsError('choose_empty_destination')
    out.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=out.parent) as temp:
        stage = Path(temp)/'draft'
        stage.mkdir()
        (stage/'archive.json').write_text(json.dumps(archive), encoding='utf-8')
        with gzip.open(stage/'inventory.jsonl.gz','wt', encoding='utf-8') as f:
            for row in groups:
                f.write(json.dumps(row, separators=(',',':'))+'\n')
                progress.advance()
        by_id = {r['id']:r for r in groups}
        for name, records in [('pilot', pilot), ('controls', sample)]:
            data = [dict(p, identity=by_id[p['id']]) for p in records]
            (stage/(name+'.json')).write_text(json.dumps(dict(status='HOLD', dispatch=False,
                revision=report['revision'], records=data), indent=2),encoding='utf-8')
        checks = verify_sources([dict(r, identity=by_id[r['id']]) for r in pilot], sources, progress)
        save_report(stage, checks, pilot)
        report['source_checks'] = checks['checks']
        report['outputs'] = {p.name:file_digest(p) for p in stage.iterdir()}
        (stage/'summary.json').write_text(json.dumps(report,indent=2),encoding='utf-8')
        stage.rename(out)


def prepare(manifest, out):
    revision, seed = manifest['revision'], manifest['seed']
    with progress_operation(f'Review B1+B2 | rev {revision} | verifica input locali') as op:
        paths = inputs(manifest)
        runs = Path(manifest['files']['geometry']['path']).parent
        op.phase('R1 | riuso storico e ricevute')
        inventory, holds = exclusions(paths, revision)
        archive = supplement(read(paths['receipt_plan']), read(paths['batches']), runs, op)
        bindings = reconcile(paths,inventory,op,runs)
        archive['historical_bindings'] = bindings
        holds.update(map(tuple, bindings['protected_keys']))
        for digest, number in archive['reviewed']:
            inventory.history.record(dict(source_digest=digest, original_page=number), 'legacy_reading')
        for lot, ref in archive['manual_refs']:
            inventory.history.canonical[lot,ref].add('legacy_manual')
        holds.update(map(tuple, archive['context_hold']))
        pages = collect(paths, revision, inventory, holds, op)
        op.phase('R2 | confronto densità, alias, quote e controlli')
        density(pages)
        groups = list(physical_groups(pages, seed))
        pilot, sample = select(groups, seed=seed)
        counts = Counter((r['block'],r['quota']) for r in pilot)
        summary = dict(schema='nursind.review.pilot.draft.v1', status='PARTIAL', revision=revision,
                       manifest=fingerprint(manifest), seed=seed, dispatch=False, admitted=0,
                       history=inventory.summary(), archive=archive['counts'], bindings=bindings['counts'],
                       prior_holds=len(holds),
                       references=len(pages), physical=len(groups),
                       protected=sum(bool(r['protected']) for r in groups),
                       other_holds=sum(bool(r['hold']) and not r['protected'] for r in groups),
                       control_counts=Counter(r['block'] for r in sample), pilot=len(pilot),
                       first=Counter(r['block'] for r in pilot if r['first']),
                       flags=Counter(flag for r in groups for flag in r['flags']),
                       quotas={b:{q:dict(target=n,drafted=counts[b,q],missing=n-counts[b,q])
                                  for q,n in quotas.items()} for b,quotas in QUOTAS.items()})
        op.phase('R2 | salvataggio bozza diagnostica', total=len(groups))
        if inputs(manifest) != paths:
            raise ValueError('inputs_changed')
        publish(out,groups,pilot,sample,summary,op,archive,runs/'sources')
        op.finish(status='partial', details=f"riferimenti={len(pages)} | fisiche={len(groups)} | "
                  f"protette={summary['protected']} | bozza={len(pilot)} | controlli={len(sample)} | "
                  f"PDF verificati={summary['source_checks']['BOUND']}/{len(pilot)} | "
                  f"inviate=0 | storico non attestato | {out}")
        return summary


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--manifest', required=True, type=Path)
    parser.add_argument('--out', required=True, type=Path)
    parser.add_argument('--verbose', action='store_true')
    parser.add_argument('--json', action='store_true')
    args = parser.parse_args(argv)
    setup_logging(args.verbose)
    try:
        summary = prepare(read(args.manifest), args.out)
    except (OSError, ValueError, KeyError, TypeError, sqlite3.Error) as exc:
        logger.error('Review B1+B2 | fallita | %s',type(exc).__name__)
        if args.json:
            print(json.dumps(dict(status='FAILED',error=type(exc).__name__)))
        return 1
    print(json.dumps(summary) if args.json else
          f"Review B1+B2 | PARTIAL | bozza={summary['pilot']} | invii=0 | {args.out/'summary.json'}")
    return 2


if __name__ == '__main__':
    raise SystemExit(main())
