"""Resumable expectations for source-proven non-native pages of both blocks."""
from collections import defaultdict
from contextlib import closing
import csv
import json
from pathlib import Path
import sqlite3

from core.drive.io_json import write_json
from core.documents.pdf_sources import PDFSources
from core.pipeline.fingerprints import fingerprint, file_digest
from core.pipeline.progress import progress_operation
from core.workspace import global_parser_replay as replay
from core.workspace.attendance_expectations import assess_pages
from core.workspace.attendance_preview import policy, report_path


def journal_directory(workspace, revision, producer=None):
    return Path(workspace).resolve().parent/'diagnostics'/'attendance-discovery'/str(revision)/(producer or policy())


def non_native_inventory(census):
    """Use physical PDF identity, never infer native absence from missing OCR words."""
    selected = set()
    with Path(census).open(encoding='utf-8-sig',newline='') as stream:
        for row in csv.DictReader(stream):
            if row['lot'].startswith(('Blocco 1/','Blocco 2-input/')) and row['native_chars']=='0':
                selected.add((row['lot'],row['sha256'],int(row['page'])))
    return selected


def discover(workspace, census, *, limit=10):
    """One read-only pass. Journal is separate, keyed to exact Workspace revision.

    Groups include all non-native pages of a registered person within a lot,
    crossing source documents/months. Unknown identities stay document-local.
    Native pages never enter the assessment, even as pairing context.
    """
    if not 1<=limit<=100:
        raise ValueError('discovery_limit_must_be_one_to_hundred')
    workspace = Path(workspace).resolve()
    with progress_operation('Attendance discovery | both blocks | non-native only') as progress:
        progress.phase('Attendance discovery | read physical source census')
        inventory = non_native_inventory(census)
        with closing(replay.ro(workspace)) as db:
            db.execute('BEGIN')
            revision = replay.revision(db)
            identity = dict(policy=policy(),census=file_digest(census),revision=revision)
            output = journal_directory(workspace,revision,identity['policy'])
            output.mkdir(parents=True,exist_ok=True)
            with closing(sqlite3.connect(output/'journal.sqlite')) as out:
                out.executescript('create table if not exists meta(key primary key,value); create table if not exists groups(id primary key,signature,payload); create table if not exists pages(lot,ref,group_id,primary key(lot,ref));')
                old = out.execute("select value from meta where key='identity'").fetchone()
                if old and json.loads(old[0])!=identity:
                    raise ValueError('discovery_policy_or_census_changed_choose_fresh_revision')
                out.execute('insert or ignore into meta values(?,?)',('identity',json.dumps(identity)))
                out.commit()
                progress.phase('Attendance discovery | select exact non-native source pages')
                groups = defaultdict(list)
                page_documents = {}
                # Read each document's large JSON once, never once per page.
                documents = {(r['lot'],r['id']):r['sha'] for r in db.execute("select lot,id,json_extract(payload,'$.source_digest') sha from documents where lot like 'Blocco 1/%' or lot like 'Blocco 2-input/%'")}
                for row in db.execute("select p.lot,p.ref,p.doc,p.number,json_extract(q.payload,'$.employee_id') person from pages p join explorer_projection q on q.lot=p.lot and q.ref=p.ref and q.stage='effective' where p.lot like 'Blocco 1/%' or p.lot like 'Blocco 2-input/%'"):
                    if (row['lot'],documents[(row['lot'],row['doc'])],row['number']) in inventory:
                        group = fingerprint([row['lot'],row['person'] or row['doc']])
                        groups[group].append((row['lot'],row['ref']))
                        page_documents[(row['lot'],row['ref'])] = row['doc']
                counts = dict(groups=len(groups),pages=sum(map(len,groups.values())),processed=0,reused=0,pending=0,failed=0,held_pages=0)
                pdfs = PDFSources(workspace.parent/'sources')
                verified_sources = {}
                progress.phase('Attendance discovery | monthly and E/U groups',total=len(groups))
                for key,refs in sorted(groups.items()):
                    paths = {report_path(workspace,revision,lot,page_documents[(lot,ref)]) for lot,ref in refs}
                    signature = fingerprint([refs,sorted((str(p),file_digest(p)) for p in paths if p.is_file())])
                    prior = out.execute('select signature,payload from groups where id=?',(key,)).fetchone()
                    if prior and prior[0]==signature:
                        counts['reused'] += 1
                        counts['held_pages'] += replay.unpack(prior[1]).get('held_pages',0)
                    elif counts['processed']>=limit:
                        counts['pending'] += 1
                    else:
                        pages, rows, baseline, proposed, classification_holds = [], {}, {}, [], []
                        previews = {}
                        for lot,ref in refs:
                            raw = db.execute('select payload from detail_projection where lot=? and ref=?',(lot,ref)).fetchone()
                            if raw is None:
                                raise ValueError('discovery_missing_effective_projection')
                            detail = replay.unpack(raw[0])
                            page = detail['page']
                            baseline[ref] = fingerprint(page)
                            if page.get('diagnostics',{}).get('signals',{}).get('native_text') is True:
                                # has_text_layer may include whitespace-only PDF
                                # objects. Resolve disagreement on the exact PDF;
                                # never widen scope on the strength of old metadata.
                                import pymupdf
                                digest = documents[(lot,page_documents[(lot,ref)])]
                                if digest not in verified_sources:
                                    verified_sources[digest] = pdfs.resolve(digest)
                                source = verified_sources[digest]
                                if source is None:
                                    classification_holds.append(dict(ref=ref,reason='native_classification_source_unavailable'))
                                    continue
                                with pymupdf.open(source) as pdf:
                                    native = pdf[int(page['page_record']['page_no'])-1].get_text('text').strip()
                                if native:
                                    classification_holds.append(dict(ref=ref,reason='native_page_excluded'))
                                    continue
                            doc = page_documents[(lot,ref)]
                            if doc not in previews:
                                proposal_path = report_path(workspace,revision,lot,doc)
                                previews[doc] = json.loads(proposal_path.read_bytes()) if proposal_path.is_file() else {}
                            proposal = previews[doc]
                            if (proposal.get('status')=='COMPLETE' and proposal.get('policy')==identity['policy']
                                    and proposal.get('baseline',{}).get(ref)==fingerprint(detail)
                                    and ref in proposal.get('effective_candidate',{})):
                                page = proposal['effective_candidate'][ref]['page']
                                proposed.append(ref)
                            pages.append(page)
                            row = db.execute("select payload from explorer_projection where lot=? and ref=? and stage='effective'",(lot,ref)).fetchone()
                            rows[ref] = json.loads(row[0]) if row else {}
                        assessment = assess_pages(pages)
                        assessment['holds'].extend(classification_holds)
                        counts['held_pages'] += len(classification_holds)
                        assessment.update(scope='non_native_person_within_lot',boundary_context_complete=False,
                                          unpublished_proposal_refs=proposed)
                        states = {}
                        for ref,row in rows.items():
                            # Preserve the stored authoritative state. Expectations
                            # are not a trusted whole-page coverage assessment.
                            states[ref] = dict(before=row.get('page_state',row.get('state')),
                                diagnostic_only=bool(row.get('review_history_present') or row.get('diagnostic_only')),
                                proposed_state=None, reason='expectations_are_not_coverage_attestation')
                        result = dict(expectations=assessment,states=states,
                                      baseline=baseline,
                                      held_pages=len(classification_holds),
                                      publication='PROPOSAL_ONLY',coverage_complete_claimed=False)
                        out.execute('insert or replace into groups values(?,?,?)',(key,signature,replay.packed(result)))
                        out.executemany('insert or replace into pages values(?,?,?)',((lot,ref,key) for lot,ref in refs))
                        out.commit()
                        counts['processed'] += 1
                    progress.advance()
                counts['status'] = 'PARTIAL' if counts['pending'] or counts['failed'] or counts['held_pages'] else 'COMPLETE'
                report = dict(identity=identity,counts=counts,publication='PROPOSAL_ONLY',coverage_complete_claimed=False)
                write_json(str(output/'summary.json'),report)
                progress.finish(status='partial' if counts['status']=='PARTIAL' else 'success',details=f'{counts} report={output / "summary.json"}')
                return report,output/'summary.json'
