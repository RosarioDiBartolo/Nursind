"""Source-bound, isolated paired OCR/parser replay; no production writes."""
from contextlib import closing
from copy import deepcopy
from pathlib import Path
import json

import pdfplumber

from core.documents.pdf_sources import PDFSources
from core.documents.ocr import recognize_page
from core.documents.ocr_options import OcrOptions
from core.documents.ocr_profile import capture_profiles
from core.documents.quality import score_text_quality
from core.pipeline.fingerprints import fingerprint, file_digest
from core.semantic.models import validate_document
from core.integration.revision_values import event_attributes
from core.workspace.store import Workspace
from core.workspace.projection import build_document
from core.workspace.global_parser_replay import (
    delta, event_map, frozen_input, parse_frozen, ro, revision, unpack, need,
)


def load_bound(workspace, row, expected_revision):
    """Read the exact frozen source and layout in a short SQLite snapshot."""
    with closing(ro(workspace)) as db:
        db.execute('PRAGMA query_only=ON')
        db.execute('BEGIN')
        need(revision(db) == expected_revision, 'workspace_revision_changed')
        lot, key, ref = (row[k] for k in ('lot', 'doc_key', 'ref'))
        p = db.execute('SELECT payload,number,doc FROM pages WHERE lot=? AND ref=?',
                       (lot, ref)).fetchone()
        need(p is not None and p['doc'] == key and p['number'] == row['page_no']
             and fingerprint(json.loads(p['payload'])) == row['parsed_payload_digest'],
             'parsed_page_identity_changed')
        originals, manifest = Workspace._baseline(None, db, lot, key)
        original, = originals
        need(fingerprint(validate_document(original)) == manifest['document_hashes'][key],
             'original_document_hash_mismatch')
        need(original['source_digest'] == row['source_digest'], 'source_digest_mismatch')
        old = next(p for p in original['pages'] if p['page_ref'] == ref)
        need(old['geometry']['layout_revision'] == row['layout_revision'], 'layout_revision_changed')
        root = workspace.parent / lot
        path = Path(key).resolve()
        need(path.is_relative_to((root / 'documents' / 'docs').resolve()) and path.is_file(),
             'raw_document_unbound')
        raw = path.read_bytes()
        from hashlib import sha256
        payload = frozen_input(json.loads(raw), original)
        layout = next(p for p in payload['layout']['pages'] if p['page_no'] == row['page_no'])
        need(fingerprint(layout) == row['layout_revision'], 'frozen_layout_unbound')
        source = PDFSources(workspace.parent / 'sources').resolve(row['source_digest'])
        need(source is not None, 'source_pdf_unavailable_or_changed')
        sources = Workspace._sources(None, db, lot, key)
        detail = db.execute('SELECT payload FROM detail_projection WHERE lot=? AND ref=?',
                            (lot, ref)).fetchone()
        need(detail is not None, 'effective_baseline_missing')
        effective = unpack(detail['payload'])
        need(effective['page']['geometry']['layout_revision'] == row['layout_revision'],
             'effective_layout_changed')
        binding = dict(raw_sha=sha256(raw).hexdigest(), source_pdf_sha=row['source_digest'],
                       original_sha=fingerprint(original), frozen_input_sha=fingerprint(payload),
                       manifest_sha=fingerprint(manifest), sources_sha=fingerprint(sources),
                       effective_sha=fingerprint(effective))
        return dict(original=original, manifest=manifest, payload=payload, source=source,
                    sources=sources, root=root, old_effective=effective, binding=binding)


def substitute(payload, layout, page_no):
    """Only one page is refreshed; rebuild internally consistent extraction metadata."""
    fresh = deepcopy(payload)
    need(layout['page_no'] == page_no and layout['width'] > 0 and layout['height'] > 0,
         'fresh_page_invalid')
    need(layout.get('ocr_engine') == 'rapidocr' and not layout.get('ocr_fallback'),
         'unexpected_ocr_engine')
    text = '\n'.join(l['text'] for l in layout['lines'])
    need(bool(text.strip()) or layout.get('raster_blank') is True, 'empty_ocr_without_blank_proof')
    pages = fresh['layout']['pages']
    indexes = [i for i, p in enumerate(pages) if p['page_no'] == page_no]
    need(len(indexes) == 1, 'page_not_unique')
    old = pages[indexes[0]]
    pages[indexes[0]] = layout
    meta = fresh['extraction']['pages']
    target, = [p for p in meta if p['page_no'] == page_no]
    words = layout['words']
    confidence = round(sum(float(w['confidence']) for w in words) / len(words), 3) if words else None
    target.update(method='ocr' if text.strip() else 'blank', ocr_reason='isolated_full_page_pilot',
                  tried_vertical=False, error=None, selected_quality=score_text_quality(text),
                  ocr_engine='rapidocr', ocr_fallback=False, ocr_confidence=confidence,
                  blank_verified=bool(layout.get('raster_blank') and not text.strip()))
    extraction = fresh['extraction']
    extraction['ocr_pages'] = sum(p['method'] == 'ocr' for p in meta)
    mode = {p['method'] for p in meta if p['method'] != 'blank'}
    extraction['mode'] = ('blank' if not mode else next(iter(mode)) if len(mode) == 1 else 'mixed')
    # Preserve native full_text framing when possible. Otherwise both arms are
    # normalized to layout-derived text in execute_pair (recorded explicitly).
    old_text = '\n'.join(l['text'] for l in old['lines'])
    original_text = fresh['document']['full_text']
    if len(pages) == 1:
        fresh['document']['full_text'] = text
    elif old_text and original_text.count(old_text) == 1:
        fresh['document']['full_text'] = original_text.replace(old_text, text, 1)
    else:
        fresh['document']['full_text'] = '\n'.join(l['text'] for p in pages for l in p['lines'])
    return fresh


def event_list(page):
    return [dict(id=e['id'], origin=e.get('provenance', {}).get('origin'), **{
        k: event_attributes(e).get(k) for k in ('date', 'time', 'direction')})
            for e in event_map(page).values()]


def simulate_pair(snapshot, row, fresh, run):
    """Use same parser and same integration-source set in both isolated arms."""
    original = snapshot['original']
    old_payload = snapshot['payload']
    # Preserve exact baseline replay text, except when the old text cannot be
    # replaced uniquely; then report the controlled reframe separately.
    old_text = '\n'.join(l['text'] for p in old_payload['layout']['pages']
                         if p['page_no'] == row['page_no'] for l in p['lines'])
    reframe = len(old_payload['layout']['pages']) > 1 and (
        not old_text or old_payload['document']['full_text'].count(old_text) != 1)
    if reframe:
        old_payload = deepcopy(old_payload)
        old_payload['document']['full_text'] = '\n'.join(
            l['text'] for p in old_payload['layout']['pages'] for l in p['lines'])
    candidate_payload = substitute(old_payload, fresh, row['page_no'])
    def arm(payload):
        doc, input_sha = parse_frozen(snapshot['root'], row['doc_key'], original, payload, run)
        parsed, = [p for p in doc['pages'] if p['page_ref'] == row['ref']]
        info = dict(snapshot['manifest'], document_hashes={row['doc_key']: fingerprint(doc)})
        projection = build_document(row['lot'], doc, info, snapshot['sources'])
        details = {r[1]: unpack(r[2]) for r in projection['details']}
        detail = details[row['ref']]
        return parsed, detail, doc, details, input_sha
    pa, ea, da, deta, ia = arm(old_payload)
    pb, eb, db, detb, ib = arm(candidate_payload)
    affected = []
    for before, after in zip(da['pages'], db['pages'], strict=True):
        need(before['page_ref'] == after['page_ref'], 'document_page_identity_changed')
        ref = before['page_ref']
        if ref != row['ref']:
            raw = delta(before, after)
            eff = delta(deta[ref]['page'], detb[ref]['page'])
            if any(raw[k] or eff[k] for k in ('added_occurrences', 'removed_occurrences', 'semantic_changed_ids')):
                affected.append(dict(ref=ref, parsed=raw, effective=eff))
    protected = {e['id']: e for e in event_list(snapshot['old_effective']['page'])
                 if e['origin'] in ('ai', 'manual')}
    old_eff, new_eff = event_list(ea['page']), event_list(eb['page'])
    def protection(events):
        represented = {e['id']: e for e in events}
        return dict(missing=sorted(protected.keys() - represented.keys()),
                    changed=sorted(i for i in protected.keys() & represented.keys()
                                   if protected[i] != represented[i]))
    return dict(frozen_parser=dict(events=event_list(pa), effective=old_eff,
                                   coverage=ea['coverage'], input_sha=ia,
                                   protected=protection(old_eff)),
                fresh_parser=dict(events=event_list(pb), effective=new_eff,
                                  coverage=eb['coverage'], input_sha=ib,
                                  protected=protection(new_eff)),
                raw_delta=delta(pa, pb), effective_delta=delta(ea['page'], eb['page']),
                original_effective_events=event_list(snapshot['old_effective']['page']),
                frozen_layout_sha=row['layout_revision'], fresh_layout_sha=fingerprint(fresh),
                source_rows_sha=snapshot['binding']['sources_sha'], other_page_changes=affected,
                full_text_reframed_both_arms=reframe, published=False)


def fresh_layout(snapshot, row, options):
    with pdfplumber.open(snapshot['source']) as pdf:
        need(len(pdf.pages) == len(snapshot['original']['pages']), 'pdf_page_count_mismatch')
        with capture_profiles(row['sample_id']) as profile:
            page = pdf.pages[row['page_no'] - 1]
            layout = recognize_page(page, OcrOptions(**options))
        need(file_digest(snapshot['source']) == row['source_digest'], 'source_changed_during_ocr')
        return layout, profile
