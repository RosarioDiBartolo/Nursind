"""Prepare/test declared PDF-verified additions; application requires the bundle digest."""
import argparse
import json
import logging
from pathlib import Path
import shutil

from _bootstrap import bootstrap
bootstrap()
from core.drive.logging_utils import setup_logging
from core.drive.io_json import write_json
from core.pipeline.progress import progress_operation
from core.workspace.documentary_addition_proofs import prepare
from core.workspace.documentary_addition_admission import apply_bundle, rollback
from core.workspace.documentary_addition_storage import clone_documents
from core.workspace.store import Workspace

logger=logging.getLogger(__name__)


def dry_run(args):
    with progress_operation('Documentary dry-run | declared events | isolated SQLite',total=args.expected_count) as progress:
        progress.phase('Documentary dry-run | verify source evidence')
        bundle=prepare(args.workspace,args.adjudication,args.guard,args.sources,expected_count=args.expected_count,document_key=args.document_key)
        args.output.mkdir(parents=True,exist_ok=True)
        write_json(str(args.output/'bundle.json'),bundle)
        document=bundle['pages'][0]['ref'].rsplit('#p',1)[0]
        trial=args.output/'trial.sqlite'
        progress.phase('Documentary dry-run | clone only affected document')
        documents=[document,*[p['ref'].rsplit('#p',1)[0] for p in bundle.get('duplicate_guards',[])]]
        clone_documents(args.workspace,trial,bundle['lot'],documents)
        result=apply_bundle(trial,bundle,args.output/'application',approve_digest=bundle['digest'])
        progress.phase('Documentary dry-run | verify Explorer response and rollback')
        from api.inspector import workspace_page_response
        explorer=[workspace_page_response(Workspace(trial).page(bundle['lot'],p['ref'])) for p in bundle['pages']]
        actual=[e for p in explorer for e in p['events'] if e['origin']=='documentary_verified']
        if len(actual)!=args.expected_count or any(not e['documentary_evidence'] for e in actual):
            raise ValueError('documentary_explorer_postcondition_failed')
        write_json(str(args.output/'explorer-preview.json'),explorer)
        shutil.copyfile(trial,args.output/'explorer-preview.sqlite')
        rolled=rollback(trial,result['backup'])
        result=dict(status='DRY_RUN_VERIFIED',bundle_digest=bundle['digest'],baseline_revision=bundle['revision'],
            added=args.expected_count,removed=0,changed_previous=0,live_writes=0,rollback=rolled['status'],
            explorer_events=args.expected_count,states=result['states'],preview_workspace=str(args.output/'explorer-preview.sqlite'))
        write_json(str(args.output/'summary.json'),result)
        progress.advance(args.expected_count);progress.finish(details=f'added={args.expected_count} removed=0 rollback=verified report={args.output / "summary.json"}')
    return result


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--workspace',required=True,type=Path)
    modes=p.add_mutually_exclusive_group(required=True)
    modes.add_argument('--dry-run',action='store_true');modes.add_argument('--apply',type=Path);modes.add_argument('--rollback',type=Path)
    p.add_argument('--adjudication',type=Path);p.add_argument('--guard',type=Path);p.add_argument('--sources',type=Path)
    p.add_argument('--expected-count',type=int,default=4,help='Exact declared number of confirmed events (1-64)')
    p.add_argument('--document-key',help='Exact fingerprint of lot/document; required to select one document from a batch')
    p.add_argument('--expected-revision',type=int,help='Explicit current revision for a later scoped rollback')
    p.add_argument('--output',type=Path);p.add_argument('--approve-digest')
    p.add_argument('--json',action='store_true');p.add_argument('--verbose',action='store_true')
    args=p.parse_args(argv);setup_logging(args.verbose)
    try:
        if args.dry_run:
            if not all((args.adjudication,args.sources,args.output)): raise ValueError('documentary_dry_run_inputs_required')
            result=dry_run(args)
        elif args.apply:
            if not args.output or not args.approve_digest: raise ValueError('documentary_apply_digest_and_backup_required')
            result=apply_bundle(args.workspace,json.loads(args.apply.read_bytes()),args.output,approve_digest=args.approve_digest)
        else:
            result=rollback(args.workspace,args.rollback,expected_revision=args.expected_revision)
    except Exception as exc:
        reason=str(exc) if isinstance(exc,ValueError) and str(exc).replace('_','').isalnum() else type(exc).__name__
        logger.error('Documentary additions | failed | %s',reason)
        logger.debug('Documentary failure details',exc_info=True)
        print(json.dumps(dict(status='FAILED',reason=reason)) if args.json else f'FAILED: {reason}')
        return 1
    print(json.dumps(result) if args.json else f'{result["status"]}: revision={result.get("revision",result.get("baseline_revision"))}; output={args.output or args.rollback}')
    return 0


if __name__=='__main__':
    raise SystemExit(main())
