"""Preview one bounded document with selected recovery pages; never publish LIVE changes."""
import argparse
import json
import logging
from pathlib import Path

from _bootstrap import bootstrap
bootstrap()

from core.drive.logging_utils import setup_logging
from core.drive.io_json import write_json
from core.workspace.attendance_preview import build_preview
from core.workspace.attendance_queue import run_pass
from core.workspace.attendance_discovery import discover
from core.workspace.attendance_report import index_existing, write_index
from core.workspace.attendance_inventory_audit import audit_scope

logger = logging.getLogger(__name__)


def scan_batch(workspace,census,*,limit=100,until_complete=True):
    report, output = discover(workspace,census,limit=limit)
    initial_identity = report['identity']
    passes = 1
    while until_complete and report['counts']['pending'] and not report['counts']['failed']:
        logger.info('Attendance discovery batch | pass=%d completed | pending=%d held_pages=%d | resuming checkpoint',
                    passes,report['counts']['pending'],report['counts']['held_pages'])
        if not report['counts']['processed']:
            raise ValueError('discovery_batch_made_no_progress')
        report,output = discover(workspace,census,limit=limit)
        if report['identity']!=initial_identity:
            raise ValueError('discovery_batch_snapshot_changed')
        passes += 1
    if until_complete:
        logger.info('Attendance discovery batch | final | passes=%d status=%s pending=%d failed=%d held_pages=%d report=%s',
                    passes,report['counts']['status'],report['counts']['pending'],report['counts']['failed'],report['counts']['held_pages'],output)
    scope,scope_path=audit_scope(workspace,census)
    if scope['identity']!=report['identity']:
        raise ValueError('discovery_scope_snapshot_changed')
    status='PARTIAL' if scope['status']=='PARTIAL' else report['counts']['status']
    report=dict(report,status=status,counts=dict(report['counts'],status=status),
                source_scope=scope,source_scope_report=str(scope_path))
    output=output.with_name('batch-summary.json')
    write_json(str(output),report)
    logger.info('Attendance discovery | final source-bound outcome | status=%s scan=%d blank_hold=%d report=%s',
                status,scope['counts'].get('scan',0),scope['counts'].get('held',0),output)
    return report,output


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--workspace', type=Path, required=True)
    parser.add_argument('--lot')
    parser.add_argument('--document', help='Exact existing Workspace document identity')
    parser.add_argument('--ref', action='append', help='Exact page identity; bounded document scope')
    parser.add_argument('--medium-archive', type=Path, help='Immutable Medium archive with verified exclusion ledger')
    parser.add_argument('--discover-medium', action='store_true', help='One resumable pass over new eligible receipts')
    parser.add_argument('--discover-scans', action='store_true', help='Expectations on all census-proven non-native pages')
    parser.add_argument('--until-complete', action='store_true', help='Resume scan discovery passes until no groups remain pending')
    parser.add_argument('--index-existing', action='store_true', help='Prepare lightweight Explorer indexes without replay')
    parser.add_argument('--audit-scope', action='store_true', help='Bind scan/blank/unknown census classes; never run OCR')
    parser.add_argument('--census', type=Path, help='Source census; with --discover-medium also refresh affected monthly/E/U groups')
    parser.add_argument('--limit', type=int, default=3, help='Documents per discovery pass (1-10); one worker')
    parser.add_argument('--detached-audit', type=Path, help='Opt-in sealed La Spezia diagnostic history; no operational clearance')
    parser.add_argument('--document-key', action='append', help='Restrict detached diagnostics to a document key from its plan')
    parser.add_argument('--plan-only', action='store_true', help='Save exact detached diagnostic selection without replay')
    parser.add_argument('--json', action='store_true')
    parser.add_argument('--verbose', action='store_true')
    args = parser.parse_args(argv)
    setup_logging(args.verbose)
    try:
        if args.document_key and not args.detached_audit:
            raise ValueError('document_key_requires_detached_audit')
        if (args.detached_audit or args.plan_only) and (not args.discover_medium or not args.detached_audit
                or any((args.census,args.audit_scope,args.index_existing,args.discover_scans))):
            raise ValueError('detached_audit_requires_only_medium_discovery')
        if args.until_complete and not args.discover_scans:
            raise ValueError('until_complete_requires_scan_discovery')
        if args.audit_scope:
            if not args.census or any((args.index_existing,args.discover_scans,args.discover_medium,args.lot,args.document,args.ref,args.medium_archive)):
                raise ValueError('scope_audit_requires_only_workspace_and_census')
            report,output = audit_scope(args.workspace,args.census)
        elif args.index_existing:
            if any((args.discover_scans,args.discover_medium,args.census,args.lot,args.document,args.ref,args.medium_archive)):
                raise ValueError('index_requires_only_workspace_and_limit')
            report,output = index_existing(args.workspace,limit=args.limit)
        elif args.discover_scans:
            if not args.census or args.discover_medium or args.lot or args.document or args.ref or args.medium_archive:
                raise ValueError('scan_discovery_requires_only_workspace_and_census')
            report,output=scan_batch(args.workspace,args.census,limit=args.limit,until_complete=args.until_complete)
        elif args.discover_medium:
            if not args.medium_archive or args.lot or args.document or args.ref:
                raise ValueError('discovery_requires_only_workspace_and_medium_archive')
            options = dict(limit=args.limit)
            if args.detached_audit:
                options.update(detached_audit=args.detached_audit,plan_only=args.plan_only,document_keys=args.document_key)
            report, output = run_pass(args.workspace,args.medium_archive,**options)
            if not args.detached_audit:
                index_existing(args.workspace,limit=args.limit)
            if args.census:
                expectations,expectations_path=scan_batch(args.workspace,args.census)
                if expectations['identity']['revision']!=report['revision']:
                    raise ValueError('medium_expectations_revision_changed')
                report=dict(report,expectations_report=str(expectations_path),
                            expectations_status=expectations['status'],
                            status='PARTIAL' if report['status']!='COMPLETE' or expectations['status']!='COMPLETE' else 'COMPLETE')
                write_json(str(output),report)
                logger.info('Attendance pipeline | Medium and expectations published | status=%s expectations=%s report=%s',
                            report['status'],expectations_path,output)
        else:
            if not args.lot or not args.document or not args.ref:
                raise ValueError('exact_document_and_page_scope_required')
            report, output = build_preview(args.workspace, args.lot, args.document, args.ref, medium_archive=args.medium_archive)
            write_index(report,output)
    except Exception as exc:
        reason = str(exc) if isinstance(exc, ValueError) and str(exc).replace('_','').isalnum() else type(exc).__name__
        logger.error('Attendance preview | failure | %s', reason)
        if args.verbose:
            logger.debug('Preview failure details', exc_info=True)
        print(json.dumps(dict(status='FAILED', error=type(exc).__name__)) if args.json
              else 'Anteprima non completata; consultare la diagnostica su stderr.')
        return 1
    if args.json:
        print(json.dumps(dict(report, report_path=str(output)), ensure_ascii=False))
    else:
        if args.audit_scope:
            c=report['counts']
            print(f'{report["status"]}: {c.get("scan",0)} scansioni, {c.get("no_text_no_image",0)} senza testo né immagini, {c.get("held",0)} HOLD, {c.get("unmapped",0)} non associati. Report: {output}')
        elif args.index_existing:
            c = report['counts']
            print(f'{report["status"]}: {c["processed"]} indici creati, {c["reused"]} riusati, {c["failed"]} errori, {c["pending"]} in attesa. Report: {output}')
        elif args.discover_scans:
            c = report['counts']
            print(f'{report["status"]}: {c["pages"]} pagine senza testo nativo, {c["processed"]} gruppi elaborati, {c["reused"]} riusati, {c["pending"]} in attesa; {report["source_scope"]["counts"].get("held",0)} HOLD di origine. Report: {output}')
        elif args.discover_medium:
            print(f'{report["status"]}: {report["processed"]} documenti, {report["reused"]} riusati, {report["held"]} sospesi, {report["pending"]} in attesa. Report: {output}')
        else:
            c = report['counts']
            print(f'{report["status"]}: {c["succeeded"]}/{c["selected"]} pagine; {c["failed"]} limitate. Report: {output}')
    return 0 if report['status']=='COMPLETE' else 2


if __name__ == '__main__':
    raise SystemExit(main())
