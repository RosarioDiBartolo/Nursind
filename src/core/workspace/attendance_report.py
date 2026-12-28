"""Bounded display indexes over sealed full proposals, without parser replay."""
from contextlib import closing
import json
from pathlib import Path
import re

from core.drive.io_json import write_json
from core.pipeline.fingerprints import file_digest
from core.pipeline.progress import progress_operation
from core.workspace.attendance_preview import policy
from core.workspace.global_parser_replay import ro, revision


def write_index(report, path):
    path = Path(path)
    summary = {k:v for k,v in report.items() if k not in ('candidate','effective_candidate','receipts')}
    summary['source_report_sha256'] = file_digest(path)
    output = path.with_suffix('.index.json')
    write_json(str(output),summary)
    return output


def index_existing(workspace, *, limit=10):
    """Reindex exact current reports only; never recalculate their contents."""
    if not 1<=limit<=100:
        raise ValueError('index_limit_must_be_one_to_hundred')
    workspace = Path(workspace).resolve()
    with progress_operation('Attendance indexes | existing proposals | no replay') as progress:
        with closing(ro(workspace)) as db:
            rev = revision(db)
        directory = workspace.parent/'diagnostics'/'attendance-preview'/str(rev)
        files = sorted(p for p in directory.glob('*.json') if re.fullmatch('[a-f0-9]{64}',p.stem))
        counts = dict(processed=0,reused=0,skipped=0,failed=0,pending=0)
        producer = policy()
        progress.phase('Attendance indexes | verify and summarize',total=len(files))
        for path in files:
            try:
                index = path.with_suffix('.index.json')
                if path.is_symlink() or path.stat().st_size>128*1024*1024:
                    counts['failed'] += 1
                elif index.is_file() and json.loads(index.read_bytes()).get('source_report_sha256')==file_digest(path):
                    counts['reused'] += 1
                elif counts['processed']>=limit:
                    counts['pending'] += 1
                else:
                    digest = file_digest(path)
                    report = json.loads(path.read_bytes())
                    if report.get('policy')!=producer or report.get('revision')!=rev:
                        counts['skipped'] += 1
                    elif file_digest(path)!=digest:
                        counts['failed'] += 1
                    else:
                        write_index(report,path)
                        counts['processed'] += 1
            except (OSError,ValueError,TypeError):
                counts['failed'] += 1
            progress.advance()
        result = dict(status='PARTIAL' if counts['failed'] or counts['pending'] else 'COMPLETE',counts=counts)
        directory.mkdir(parents=True,exist_ok=True)
        output = directory/'index-summary.json'
        write_json(str(output),result)
        progress.finish(status='partial' if result['status']=='PARTIAL' else 'success',details=f'{counts} report={output}')
        return result,output
