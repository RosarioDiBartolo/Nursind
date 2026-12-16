"""Pilot Workspace CLI: local sources and common composition engine."""
import argparse
import json
from pathlib import Path

from _bootstrap import bootstrap
bootstrap()

from core.workspace.store import Workspace
from core.workspace.composition import Profile
from core.integration.review_inputs import route_review


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--db',type=Path)
    sub = parser.add_subparsers(dest='command',required=True)
    init = sub.add_parser('init')
    imp = sub.add_parser('import-lot')
    imp.add_argument('lot')
    imp.add_argument('artifacts',type=Path)
    bulk = sub.add_parser('import-block',help='Import missing lots and refresh outdated projections')
    bulk.add_argument('block',nargs='?',help='Block name; omit for all runs')
    bulk.add_argument('--runs',type=Path,default=Path('runs'))
    for name in ('sources','pages','refresh','compose','compare','period','revoke','activate','integrate','delivery','counts','sync','detached'):
        cmd = sub.add_parser(name)
        cmd.add_argument('lot')
        if name in ('delivery','counts'):
            cmd.add_argument('--runs',type=Path,default=Path('runs'))
        if name == 'compose':
            cmd.add_argument('--no-ai',action='store_true')
            cmd.add_argument('--no-manual',action='store_true')
            cmd.add_argument('--no-adjacent',action='store_true')
            cmd.add_argument('--no-period-recovery',action='store_true')
            cmd.add_argument('--disable-source',action='append',default=[])
        if name == 'period':
            cmd.add_argument('page_ref')
            cmd.add_argument('period')
        if name in ('revoke','activate'):
            cmd.add_argument('source_id')
            if name=='activate':
                cmd.add_argument('--replace',action='store_true')
        if name=='pages':
            cmd.add_argument('--missing-period',action='store_true')
            cmd.add_argument('--employee',default='')
            cmd.add_argument('--name',default='')
            cmd.add_argument('--open-only',action='store_true')
            cmd.add_argument('--offset',type=int,default=0)
        if name == 'integrate':
            cmd.add_argument('response',type=Path)
            cmd.add_argument('--package',type=Path,required=True)
            cmd.add_argument('--run',type=Path,required=True)
            cmd.add_argument('--assignment',required=True)
    args = parser.parse_args()
    ws = Workspace(args.db or (getattr(args,'runs',Path('runs'))/'.workspace.sqlite'))
    if args.command=='init':
        ws.initialize()
        result = {'initialized':True}
    elif args.command=='import-block':
        from core.workspace.migrate import import_block
        result=import_block(ws,args.runs,args.block)
    elif args.command=='import-lot':
        result = ws.import_lot(args.lot,args.artifacts)
    elif args.command in ('delivery','counts'):
        from core.workspace.delivery import build_lot
        result=build_lot(ws,args.lot,args.runs,publish=args.command=='delivery')
    elif args.command=='sync':
        result=ws.sync_lot(args.lot)
    elif args.command=='detached':
        result=[{k:v for k,v in item.items() if k!='payload'} for item in ws.detached(args.lot)]
    elif args.command=='sources':
        result = [{k:v for k,v in s.items() if k!='payload'} for s in ws.sources(args.lot)]
    elif args.command=='pages':
        result = ws.pages(args.lot,employee=args.employee,name=args.name,missing_period=args.missing_period,
                          open_only=args.open_only,offset=args.offset)
    elif args.command=='refresh':
        result = ws.refresh(args.lot)
    elif args.command=='compose':
        p = Profile(ai=not args.no_ai,manual=not args.no_manual,historical_ai=not args.no_ai,
                    adjacent_recovery=not args.no_adjacent,period_recovery=not args.no_period_recovery,
                    disabled_sources=tuple(args.disable_source))
        result = summary(ws.compose(args.lot,p))
    elif args.command=='compare':
        # One read transaction pins both sides to exactly the same sources.
        with ws.transaction() as db:
            result = {'baseline':summary(ws._compose(db,args.lot,Profile(adjacent_recovery=False))),
                      'candidate':summary(ws._compose(db,args.lot))}
    elif args.command=='period':
        page = ws.set_period(args.lot,args.page_ref,args.period)
        result = {k:page[k] for k in ('revision','source_id','ready_delta','coverage')}
    elif args.command in ('revoke','activate'):
        page = ws.set_active(args.lot,args.source_id,args.command=='activate',replace=getattr(args,'replace',False))
        result = {k:page[k] for k in ('revision','ready','coverage')}
    else:
        routed = route_review(args.run,args.package,args.response)
        if args.assignment not in routed['groups']:
            raise ValueError('Assignment not in package')
        payload = {**routed['payload'],'pages':routed['groups'][args.assignment]}
        result = ws.import_ai(args.lot,payload)
    print(json.dumps(result,ensure_ascii=False))
    if args.command=='import-block' and (result['counts']['failed'] or result['counts']['missing_parsed']):
        return 1
    return 0


def summary(result):
    report = result['report']
    return dict(revision=result['revision'],profile=result['profile'],ready_events=report['ready_events'],
                gap_states=report['gap_states'],coverage=report['event_coverage']['summary'])


if __name__=='__main__':
    raise SystemExit(main())
