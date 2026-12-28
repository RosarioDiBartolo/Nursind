"""Bind physical census classes to discovery pages without OCR or blank inference."""
from collections import Counter
from contextlib import closing
import csv
import json
from pathlib import Path
import sqlite3

from core.drive.io_json import write_json
from core.pipeline.fingerprints import file_digest
from core.pipeline.progress import progress_operation
from core.workspace.attendance_discovery import journal_directory
from core.workspace.attendance_preview import policy
from core.workspace.global_parser_replay import ro, revision


def audit_scope(workspace,census):
    workspace=Path(workspace).resolve()
    with progress_operation('Attendance source scope | census bindings | no OCR') as progress:
        progress.phase('Attendance source scope | read physical classes')
        inventory={}
        counts=Counter()
        with Path(census).open(encoding='utf-8-sig',newline='') as stream:
            for row in csv.DictReader(stream):
                if not row['lot'].startswith(('Blocco 1/','Blocco 2-input/')):
                    continue
                if row['native_chars']!='0':
                    counts['native_out_of_scope']+=1
                    continue
                key=(row['lot'],row['sha256'],int(row['page']))
                inventory[key]=row['status']
                counts[row['status']]+=1
        progress.phase('Attendance source scope | bind exact Workspace references')
        with closing(ro(workspace)) as db:
            db.execute('BEGIN')
            rev=revision(db)
            documents={(r['lot'],r['id']):r['sha'] for r in db.execute("select lot,id,json_extract(payload,'$.source_digest') sha from documents")}
            records=[]
            matched=set()
            for row in db.execute('select lot,ref,doc,number from pages'):
                key=(row['lot'],documents[(row['lot'],row['doc'])],row['number'])
                kind=inventory.get(key)
                if kind is None:
                    continue
                matched.add(key)
                status='ELIGIBLE_SOURCE_CENSUS' if kind=='scan' else 'HOLD'
                reason=('no_native_text_scan' if kind=='scan' else 'no_text_no_image_requires_blank_proof'
                        if kind=='no_text_no_image' else 'unknown_source_origin')
                records.append((row['lot'],row['ref'],key[1],key[2],kind,status,reason))
        counts.update(selected=len(records),unmapped=len(inventory.keys()-matched),
                      held=sum(r[5]=='HOLD' for r in records))
        output=journal_directory(workspace,rev)
        identity=dict(revision=rev,census=file_digest(census),policy=policy())
        progress.phase('Attendance source scope | await journal writer')
        with closing(sqlite3.connect(output/'journal.sqlite',timeout=30)) as db:
            db.execute('BEGIN IMMEDIATE')
            existing=db.execute("select value from meta where key='identity'").fetchone()
            if existing is None or json.loads(existing[0])!=identity:
                raise ValueError('scope_audit_requires_current_discovery_journal')
            progress.phase('Attendance source scope | publish bound classes',total=1)
            db.execute('create table if not exists source_scope(lot,ref,sha,page,kind,status,reason,primary key(lot,ref))')
            db.executemany('insert or replace into source_scope values(?,?,?,?,?,?,?)',records)
            result=dict(identity=identity,counts=dict(counts),status='PARTIAL' if counts['held'] or counts['unmapped'] else 'COMPLETE',
                        coverage_complete_claimed=False,publication='PROPOSAL_ONLY',cid_extension='PROVENANCE_REQUIRED_SEPARATE_SCOPE')
            db.execute('insert or replace into meta values(?,?)',('source_scope_audit',json.dumps(result)))
            db.commit()
        report=output/'source-scope-summary.json'
        write_json(str(report),result)
        progress.advance()
        progress.finish(status='partial' if result['status']=='PARTIAL' else 'success',details=f'{dict(counts)} report={report}')
        return result,report
