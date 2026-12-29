"""Verify the candidate PDF bindings without reading page text or producing images."""
from collections import Counter
import json

import pymupdf

from core.documents.pdf_sources import PDFSources
from core.pipeline.fingerprints import file_digest


def verify_sources(records, source_dir, progress):
    store = PDFSources(source_dir)
    documents, receipts = {}, []
    progress.phase('R3 | integrità dei PDF, nessun rendering', total=len(records))
    for record in records:
        page = record['identity']
        digest, number = page['sha'], page['page']
        if page['protected'] or page['hold'] or page['dispatch'] or record['dispatch']:
            raise ValueError('invalid_draft_item')
        if digest not in documents:
            progress.set_activity('verifica SHA e numero di pagine')
            source = store.resolve(digest)
            state, count = 'MISSING_OR_CHANGED', 0
            if source:
                try:
                    with pymupdf.open(str(source), filetype='pdf') as pdf:
                        if pdf.is_pdf and not pdf.is_repaired and not pdf.needs_pass:
                            state, count = 'BOUND', pdf.page_count
                        else:
                            state = 'INVALID_PDF'
                except (RuntimeError, ValueError):
                    state = 'UNREADABLE_PDF'
            documents[digest] = state, count
        state, count = documents[digest]
        if state == 'BOUND' and not 1 <= number <= count:
            state = 'PAGE_OUT_OF_RANGE'
        receipts.append(dict(id=record['id'], block=record['block'], quota=record['quota'],
                             first=record['first'], source=state, source_pages=count,
                             original_page=number, aliases=len(page['aliases']),
                             mask='NOT_RENDERED', action='HOLD', dispatch=False))
        progress.advance()
    return dict(status='HOLD', documents=len(documents), physical=len(records),
                checks=Counter(r['source'] for r in receipts), rendered=0, sent=0, receipts=receipts)


def save_report(folder, report, pilot):
    report['pilot_sha256'] = file_digest(folder/'pilot.json')
    report['first'] = [r['id'] for r in pilot if r['first']]
    (folder/'preflight.json').write_text(json.dumps(report,indent=2),encoding='utf-8')
