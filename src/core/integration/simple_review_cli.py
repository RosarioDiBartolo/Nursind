"""Arguments and orchestration for the portable prepare/receive round trip."""
from pathlib import Path

from core.integration.review_package import prepare_package
from core.integration.review_receive import receive_review
from core.integration.ai_review_apply import apply_review
from core.integration.workspace_review_cli import add_selection_options
from core.semantic.cli import add_scope, add_json_option, print_result


def add_simple_commands(ops):
    prepare = ops.add_parser('prepare', help='Un unico ZIP pronto da caricare nel notebook Colab')
    add_scope(prepare)
    prepare.add_argument('--out',required=True,type=Path)
    prepare.add_argument('--limit',type=int)
    add_selection_options(prepare, allow_ready=True)
    receive = ops.add_parser('receive', help='Acquisisci observations.json da Colab, senza approvare correzioni')
    receive.add_argument('--run',required=True,type=Path,help='Run locale originale del pacchetto')
    receive.add_argument('input',type=Path)
    receive.add_argument('--package',required=True,type=Path)
    receive.add_argument('--validate-only',action='store_true')
    apply = ops.add_parser('apply', help='Parser + osservazioni AI: pubblica Effective Documents senza collect')
    apply.add_argument('input', type=Path)
    apply.add_argument('--run', required=True, type=Path)
    apply.add_argument('--package', required=True, type=Path)
    apply.add_argument('--out-run', type=Path, help='Run separata per una prova senza modificare gli effective originali')
    for parser in (prepare,receive,apply):
        parser.add_argument('--verbose',action='store_true')
        add_json_option(parser)


def execute_simple(args):
    if args.action == 'prepare':
        result = prepare_package(args.run,args.out,lot=args.lot,
                                 limit=args.limit,expected=args.expected,refs=args.page,criteria=args.selection)
        message = (f'prepare | pagine uniche={result["pages"]} | copie riusate={result["duplicates"]}'
                   f' | ZIP={result["package"]}')
        failed = False
    elif args.action == 'apply':
        result = apply_review(args.run,args.package,args.input,out_run=args.out_run)
        message = (f'apply | stato={result["status"]} | eventi={result["counts"]}'
                   f' | lotti={len(result["lots"])} | report={result["report"]}')
        failed = result['status'] != 'success'
    else:
        result = receive_review(args.run,args.package,args.input,ingest=not args.validate_only)
        message = (f'receive | stato={result["status"]} | persistite={result["persisted"]}'
                   f' | versi dedotti={result["inferred_directions"]}'
                   f' | pagine mancanti={result["missing_pages"]} | report={result["report"]}')
        failed = result['status'] != 'success'
    print_result(result,message,full_json=args.json)
    return int(failed)
