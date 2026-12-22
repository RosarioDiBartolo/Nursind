"""Export reproducible page-search groups from a read-only Workspace snapshot.

The local SQL must return lot and page_ref columns; optional numeric evidence
columns are retained. SQL is never sent to or executed by the HTTP service.
"""
import argparse
import json
from pathlib import Path
import sqlite3

from _bootstrap import bootstrap
bootstrap()

from core.drive.fs_utils import atomic_output
from core.drive.logging_utils import setup_logging
from core.integration.workspace_review import registered_workspace
from core.pipeline.progress import progress_operation
from core.run_manifest import select_lots
from core.workspace.page_search import search


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run', required=True,type=Path)
    parser.add_argument('--lot', action='append')
    parser.add_argument('--query-file',required=True,type=Path)
    parser.add_argument('--out',required=True,type=Path)
    parser.add_argument('--json',action='store_true')
    parser.add_argument('--verbose',action='store_true')
    args=parser.parse_args(argv)
    setup_logging(args.verbose)
    try:
        roots=select_lots(args.run,args.lot)
        registered=registered_workspace(roots)
        if not registered:
            raise ValueError('No registered Workspace')
        ws,lots=registered
        output=args.out.resolve()
        if output in (ws.path,args.query_file.resolve()) or any(output.is_relative_to(Path(p).resolve()) for p in roots.values()):
            raise ValueError('Output must remain outside source artifacts and database')
        with progress_operation('Ricerca pagine | Workspace') as progress:
            result=search(ws.path,args.run.name,lots.values(),args.query_file.read_text(encoding='utf-8-sig'))
            with atomic_output(output,encoding='utf-8') as stream:
                json.dump(result,stream,ensure_ascii=False,indent=2,allow_nan=False)
            count=len(result['groups'][0]['pages'])
            progress.finish(details=f'pagine={count} | output={output}')
        print(json.dumps(result,ensure_ascii=False,allow_nan=False) if args.json else f'Ricerca | pagine={count} | revisione={result["workspace_revision"]} | output={output}')
        return 0
    except (ValueError,OSError,sqlite3.Error) as exc:
        import logging
        logging.getLogger(__name__).error('Ricerca fallita: %s',type(exc).__name__)
        return 2


if __name__=='__main__':
    raise SystemExit(main())
