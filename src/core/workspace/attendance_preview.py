"""Bounded document preview using frozen OCR and the canonical Workspace composition."""
from contextlib import closing
from hashlib import sha256
import json
import logging
from pathlib import Path
from time import monotonic

from core.documents.pdf_sources import PDFSources
from core.drive.io_json import write_json
from core.pipeline.fingerprints import code_digest, fingerprint
from core.pipeline.progress import progress_operation
from core.workspace import global_parser_replay as replay
from core.workspace.attendance_expectations import assess_pages
from core.workspace.attendance_recovery import prepare_layout
from core.workspace.attendance_medium import archive_index, load_receipt
from core.workspace.page_state_storage import source_history, archive_history
from core.workspace.attendance_scope import classify_source

logger = logging.getLogger(__name__)
SCHEMA = 'nursind.attendance_preview.v1'
MAX_PAGES = 250


def policy():
    root = Path(__file__).parent
    return fingerprint([SCHEMA, replay.current_parser(), replay.POLICY, code_digest([
        root/name for name in ('attendance_preview.py', 'attendance_recovery.py',
                              'attendance_expectations.py', 'attendance_pairs.py', 'attendance_medium.py',
                              'attendance_discovery.py', 'attendance_queue.py', 'attendance_scope.py', 'attendance_detached.py')])])


def report_path(workspace, revision, lot, document):
    return Path(workspace).resolve().parent/'diagnostics'/'attendance-preview'/str(revision)/(fingerprint([lot, document])+'.json')


def compose_candidate(artifacts, document, original, payload, manifest, sources, lot, refs, before):
    payload['document']['full_text'] = '\n'.join(l['text'] for p in payload['layout']['pages'] for l in p['lines'])
    candidate, _ = replay.parse_frozen(artifacts, document, original, payload, replay.new_run({'max_unmatched_examples_per_file': 0}))
    retained = {p['page_ref']: p for p in original['pages']}
    candidate = dict(original, pages=[p if p['page_ref'] in refs else retained[p['page_ref']] for p in candidate['pages']])
    replay.validate_document(candidate)
    projected = replay.build_document(lot, candidate, dict(manifest, document_hashes={document: fingerprint(candidate)}), sources)
    details = {r[1]: replay.unpack(r[2]) if r[1] in refs else before[r[1]] for r in projected['details']}
    return details, candidate


def raster(pdf, layout, extraction=None):
    """Render verified PDF in the recorded orthogonal frame; refuse deskew guesses."""
    import pymupdf
    from PIL import Image
    if any(layout.get(k) for k in ('ocr_deskew_degrees', 'deskew_angle', 'deskew_degrees', 'deskew')):
        raise ValueError('unsupported_deskew')
    angle = layout.get('rotation_ccw') or 0
    if angle not in (0, 90, 180, 270):
        raise ValueError('unsupported_rotation')
    with pymupdf.open(pdf) as doc:
        page = doc[int(layout['page_no'])-1]
        scope = classify_source(page.get_text('text'),extraction,source_bound=True)
        if not scope.startswith('ELIGIBLE_'):
            raise ValueError('native_page_out_of_scope')
        w, h = page.rect.width, page.rect.height
        expected = (h, w) if angle in (90, 270) else (w, h)
        if not all(abs(v/layout[k]-1) <= .015 for v, k in zip(expected, ('width', 'height'))):
            raise ValueError('incompatible_geometry')
        if w*h*(150/72)**2 > 8_000_000:
            raise ValueError('oversized_page')
        pix = page.get_pixmap(matrix=pymupdf.Matrix(150/72, 150/72), alpha=False)
        with Image.frombytes('RGB', (pix.width, pix.height), pix.samples) as raw:
            return raw.rotate(angle, expand=True)


def build_preview(workspace, lot, document, refs, *, medium_archive=None, detached_audit=None):
    """Read one consistent DB snapshot; write only a revision-bound diagnostic report."""
    workspace = Path(workspace).resolve()
    started = monotonic()
    refs = set(refs)
    if not 1 <= len(refs) <= MAX_PAGES:
        raise ValueError('select_bounded_page_scope')
    with progress_operation('Attendance preview | exact document | no OCR', total=1) as progress:
        with closing(replay.ro(workspace)) as db:
            db.execute('BEGIN')
            revision = replay.revision(db)
            row = db.execute('select artifacts,manifest from lots where id=?', (lot,)).fetchone()
            if row is None:
                raise ValueError('unknown_lot')
            artifacts, manifest = Path(row[0]), json.loads(row[1])
            count = db.execute('select count(*) from pages where lot=? and doc=?', (lot, document)).fetchone()[0]
            if not 1 <= count <= MAX_PAGES:
                raise ValueError('document_outside_bounded_preview_limit')
            progress.phase('Attendance preview | load frozen context', total=count)
            docs, _ = replay.Workspace._baseline(None, db, lot, document, parsed=manifest)
            original, = docs
            replay.need(fingerprint(replay.validate_document(original)) == manifest['document_hashes'][document], 'baseline_hash_mismatch')
            pages = {p['page_ref']: p for p in original['pages']}
            replay.need(refs <= pages.keys(), 'unknown_page_scope')
            raw = json.loads(Path(document).read_bytes())
            payload = replay.frozen_input(raw, original)
            sources = replay.Workspace._sources(None, db, lot, document)
            history = source_history(db, lot, document)
            detached_digest = None
            if detached_audit:
                from core.workspace.attendance_detached import diagnostic_history
                history, detached_digest = diagnostic_history(db, workspace.parent, lot, detached_audit)
                replay.need(not any(history.get(ref) for ref in refs), 'protected_diagnostic_page')
            has_archive = db.execute("select 1 from sqlite_master where type='table' and name='canonical_review_history'").fetchone()
            archived = archive_history(db, lot, document) if has_archive else {}
            before = {r['ref']: replay.unpack(r['payload']) for r in db.execute(
                'select d.ref,d.payload from pages p join detail_projection d on p.lot=d.lot and p.ref=d.ref where p.lot=? and p.doc=?', (lot, document))}
            replay.need(before.keys() == pages.keys(), 'incomplete_document_projection')
            producer = policy()
            watch = replay.code_watch()
            medium = archive_index(medium_archive) if medium_archive else None
            medium_proofs = {}
            if medium:
                progress.phase('Attendance preview | verify immutable Medium receipts', total=len(refs))
                for i, layout in enumerate(payload['layout']['pages']):
                    ref = next(p['page_ref'] for p in original['pages'] if int(p['page_record']['page_no'])==int(layout['page_no']))
                    if ref not in refs:
                        continue
                    new, proof = load_receipt(medium, original['source_digest'], int(layout['page_no']), lot, layout,
                                              reviewed=bool(history.get(ref) or history.get(None)
                                                  or archived.get(ref, ('',))[0]=='REVIEWED'
                                                  or any(s['ref']==ref and s.get('active', True) for s in sources)))
                    payload['layout']['pages'][i] = new
                    medium_proofs[ref] = proof
                    progress.advance()
            store = PDFSources(workspace.parent/'sources')
            pdf = store.resolve(original['source_digest'])
            signature = fingerprint([producer, detached_digest, sorted(refs), medium_proofs, pdf is not None,
                                     {ref:fingerprint(d) for ref,d in before.items()}, sources])
            output = report_path(workspace, revision, lot, document)
            if output.is_file():
                cached = json.loads(output.read_bytes())
                if cached.get('signature')==signature and cached.get('status')=='COMPLETE':
                    progress.finish(details=f'reused=1 newly_processed=0 report={output}')
                    return dict(cached, reused=True), output
            medium_before = None
            if medium:
                progress.phase('Attendance preview | compose Medium before recovery', total=1)
                medium_before, _ = compose_candidate(artifacts, document, original, payload, manifest, sources, lot, refs, before)
                progress.advance()
            progress.phase('Attendance preview | verify source and inspect selected cells', total=len(refs))
            receipts, failed = [], 0
            by_number = {int(p['page_record']['page_no']): ref for ref, p in pages.items()}
            extraction = {int(p['page_no']):p for p in raw.get('extraction',{}).get('pages',[])}
            for i, layout in enumerate(payload['layout']['pages']):
                ref = by_number[int(layout['page_no'])]
                if ref not in refs:
                    continue
                image, limitation = None, None
                try:
                    if pdf is not None:
                        image = raster(pdf, layout,extraction.get(int(layout['page_no'])))
                    else:
                        limitation = 'verified_pdf_unavailable'
                except ValueError as exc:
                    if str(exc)=='native_page_out_of_scope':
                        raise
                    limitation = 'raster_frame_unavailable'
                except (RuntimeError, IndexError):
                    limitation = 'raster_frame_unavailable'
                try:
                    proposal, evidence = prepare_layout(layout, image)
                    evidence.update(ref=ref, limitation=limitation,
                                    raster_sha256=sha256(image.tobytes()).hexdigest() if image else None)
                    receipts.append(evidence)
                    payload['layout']['pages'][i] = proposal
                    failed += int(limitation is not None)
                finally:
                    if image is not None:
                        image.close()
                progress.advance()
            progress.phase('Attendance preview | canonical parse and Effective simulation', total=1)
            after, candidate = compose_candidate(artifacts, document, original, payload, manifest, sources, lot, refs, before)
            replay.need(before.keys() == after.keys(), 'projection_scope_changed')
            progress.advance()
            progress.phase('Attendance preview | monthly and 12-hour expectations', total=1)
            results = []
            for ref in before:
                a, b = before[ref]['page'], after[ref]['page']
                results.append(dict(ref=ref, delta=replay.delta(a, b),
                                    medium_delta=replay.delta(a, medium_before[ref]['page']) if medium_before else None,
                                    recovery_delta=replay.delta(medium_before[ref]['page'], b) if medium_before else None,
                                    gaps_before=a['gaps'], gaps_after=b['gaps']))
            verified_refs = {r['ref'] for r in receipts if r['limitation'] is None}
            expectations = assess_pages([after[ref]['page'] for ref in sorted(verified_refs)])
            expectations['scope'] = 'selected_source_verified_pages'
            progress.advance()
            replay.need(replay.code_watch(watch) == watch and policy() == producer, 'producer_changed')
            if pdf is not None:
                replay.need(store.resolve(original['source_digest']) == pdf, 'source_changed')
            report = dict(schema=SCHEMA, policy=producer, revision=revision, lot=lot, document=document,
                          source_digest=original['source_digest'], selected=sorted(refs),
                          signature=signature, medium=medium_proofs, detached_audit_digest=detached_digest,
                          operational_clearance=False,
                          candidate=candidate, candidate_digest=fingerprint(candidate),
                          effective_candidate={ref:after[ref] for ref in refs},
                          baseline={ref: fingerprint(d) for ref, d in before.items()},
                          sources_digest=fingerprint(sources), receipts=receipts, pages=results,
                          expectations=expectations, publication='PROPOSAL_ONLY',
                          coverage_complete_claimed=False, status='PARTIAL' if failed else 'COMPLETE',
                          counts=dict(selected=len(refs), context=count, succeeded=len(refs)-failed,
                                      failed=failed, skipped=count-len(refs), retried=0, pending=0),
                          elapsed_seconds=round(monotonic()-started, 3))
            db.rollback()
            replay.need(replay.revision(db) == revision, 'workspace_changed_during_preview')
        output = report_path(workspace, revision, lot, document)
        progress.phase('Attendance preview | publish diagnostic report', total=1)
        output.parent.mkdir(parents=True, exist_ok=True)
        history = output.parent/'history'/(report['signature']+'.json')
        history.parent.mkdir(parents=True, exist_ok=True)
        if not history.exists():
            write_json(str(history), report)
        if output.is_file():
            previous = json.loads(output.read_bytes())
            old = history.parent/(previous['signature']+'.json')
            if not old.exists():
                write_json(str(old), previous)
        write_json(str(output), report)
        progress.advance()
        progress.finish(status='partial' if failed else 'success', details=f'counts={report["counts"]} report={output}')
        logger.info('Attendance preview | %s | elapsed=%.1fs | report=%s', report['status'], monotonic()-started, output)
        return report, output
