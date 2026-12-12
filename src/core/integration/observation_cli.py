"""Thin operator workflows for deterministic conversion and explicit revisions."""
import json
from pathlib import Path

from core.drive.io_json import write_json
from core.integration.observation_adapters import adapt_page, adapt_notebook
from core.integration.observation_contract import PAGE_STATES
from core.integration.entity_revisions import submit_entity_revision
from core.integration.review import select_lots
from core.pipeline.progress import progress_operation
from core.semantic.cli import add_scope, add_json_option, print_result
from core.semantic.merge import merge_integrations


def add_observation_commands(ops):
    adapt=ops.add_parser('adapt',help='Converti risultati esistenti senza inferenza')
    adapt.add_argument('input',type=Path)
    adapt.add_argument('--context',required=True,type=Path)
    adapt.add_argument('--page',help='page_ref o review_page_id del manifest orchestratore')
    adapt.add_argument('--format',choices=('text','notebook'),default='text')
    adapt.add_argument('--status',choices=sorted(PAGE_STATES),default='ok')
    adapt.add_argument('--model');adapt.add_argument('--agent');adapt.add_argument('--run-id')
    adapt.add_argument('--out',required=True,type=Path)
    revise=ops.add_parser('revise',help='Accetta una revisione interna esplicita')
    revise.add_argument('input',type=Path)
    revise.add_argument('--origin',choices=('manual_integration','ai_integration'),default='manual_integration')
    for cmd in (adapt,revise):
        add_scope(cmd,require_lot=True);add_json_option(cmd)
        cmd.add_argument('--verbose',action='store_true')


def execute_observation_command(args):
    _,root=next(iter(select_lots(args.run,args.lot).items()))
    with progress_operation(f'Observations | {args.action} | {root}') as progress:
        if args.action=='adapt':
            if args.out.resolve().is_relative_to(root.resolve()) or args.out.resolve() in {args.input.resolve(),args.context.resolve()}:
                raise ValueError('Output conversione esterno agli artefatti e distinto dagli input')
            context=json.loads(args.context.read_text(encoding='utf-8-sig'))
            contexts=context['pages'] if isinstance(context,dict) and 'pages' in context else [context]
            contexts=[p for p in contexts if not args.page or args.page in (p.get('page_ref'),p.get('review_page_id'))]
            if not contexts or args.format=='text' and len(contexts)!=1:
                raise ValueError('Selezionare una pagina per testo o un perimetro notebook non vuoto')
            source={'type':'ai'}
            for k,v in (('model',args.model),('agent',args.agent),('run_id',args.run_id)):
                if v: source[k]=v
            raw=args.input.read_text(encoding='utf-8-sig')
            payload=json.loads(raw) if args.format=='notebook' else raw
            result=(adapt_notebook(payload,contexts,source) if args.format=='notebook' else
                    adapt_page(payload,contexts[0],source,format='text',status=args.status))
            write_json(str(args.out),result)
            pages=result['pages'];count=sum(len(p['observations']) for p in pages)
            states={p['status'] for p in pages};status=next((s for s in ('error','truncated','partial','skipped') if s in states),'ok')
            progress.finish(status='success' if status=='ok' else 'partial',
                details=f"stato={status} | osservazioni={count} | output={args.out}")
            print_result(result,f"adapt | stato={status} | osservazioni={count} | output={args.out}",full_json=args.json)
            return int(status in {'error','truncated'})
        payload=json.loads(args.input.read_text(encoding='utf-8-sig'))
        request=payload.get('request') if payload.get('schema')=='nursind.entity-revision.v1' else payload
        result=submit_entity_revision(root,request,origin=args.origin)
        try:
            info=merge_integrations(root)
            result={**result,'published':True,'generation':info['generation']}
        except (ValueError,OSError,RuntimeError,KeyError):
            result={**result,'published':False}
        progress.finish(status='success' if result['published'] else 'partial',
            details=f"revisione={result['revision_id']} | pubblicata={result['published']} | output={root/'integration/history.json'}")
        print_result(result,f"revise | pubblicata={result['published']} | revisione={result['revision_id']} | output={root/'effective/run_manifest.json'}",full_json=args.json)
        return int(not result['published'])
