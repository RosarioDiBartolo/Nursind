"""Optional shadow-only dedup of explicitly trusted human-verification receipts.

No arbitrary tuple suppression; no sourcing evidence from untrusted payload paths.
"""
import json
from pathlib import Path

import pymupdf

from core.documents.pdf_sources import source_store
from core.integration.observation_matching import refine_position
from core.integration.revision_values import event_attributes
from core.pipeline.fingerprints import file_digest,fingerprint
from core.semantic.models import event_pairing_status


def _need(ok,reason):
    if not ok:raise ValueError(reason)


class VisualReceipts:
    """Explicit ledger SHA and immutable row/word/source bindings, indexed by page."""
    def __init__(self,path,sha,workspace_parent):
        self.path=Path(path).resolve();self.sha=sha;self.workspace_parent=Path(workspace_parent).resolve()
        _need(file_digest(self.path)==sha,'visual_ledger_checksum')
        data=json.loads(self.path.read_bytes())
        _need(data.get('schema')=='nursind.general_format_visual_evidence_cohort.v1','visual_ledger_schema')
        self.rows={};self.images={};self.pdfs={}
        for row in data['records']:
            key=(row['lot'],row['page_ref'],row['scope'],str(row['index']))
            _need(key not in self.rows and row.get('admission')=='VISUAL_EXACT_MISSING' and row.get('proof_ok') and row.get('source_geometry_ok'),'visual_ledger_duplicate_or_unverified')
            self.rows[key]=row

    def _image(self,row):
        path=(self.path.parent/row['image_file']).resolve()
        _need(path.is_relative_to(self.path.parent),'visual_image_outside_ledger')
        if path not in self.images:self.images[path]=file_digest(path)
        _need(self.images[path]==row['image_sha256'],'visual_image_checksum')

    def _geometry(self,row,layout,page):
        """Actual PDF hash + displayed page dimensions; None rotation only in
        verification copy when exact native dimensions and proof already sealed.
        No historical layout or event anchor is mutated.
        """
        lot=row['lot'];source=row['source_digest'];root=(self.workspace_parent/lot).resolve()
        _need(root.is_relative_to(self.workspace_parent),'visual_source_outside_workspace')
        key=lot,source
        if key not in self.pdfs:
            self.pdfs[key]=source_store(root).resolve(source)
        pdf=self.pdfs[key];_need(pdf is not None,'visual_pdf_hash')
        number=int(page['page_record']['page_no'])
        angle=layout.get('rotation_ccw')
        _need(angle in (None,0,90,180,270),'visual_geometry_rotation')
        with pymupdf.open(pdf) as doc:
            _need(1<=number<=len(doc),'visual_pdf_page')
            rect=doc[number-1].rect
            ow,oh=(rect.height,rect.width) if angle in (90,270) else (rect.width,rect.height)
            _need(abs(layout['width']/ow-1)<.015 and abs(layout['height']/oh-1)<.015,'visual_pdf_geometry')
        return dict(layout,rotation_ccw=0) if angle is None else layout

    def _verify(self,row,source,payload,proof,layout,page,candidate,detached):
        lot,ref=row['lot'],row['page_ref'];ids=set(row['anchor']['word_indices']);candidate_ids=set(candidate['word_indices'])
        _need(source['id'] not in detached and bool(source['active']) and source['origin']=='manual' and source['kind']=='history' and source['lot']==lot and source['ref']==ref and source['id']==fingerprint([lot,ref,source['kind'],payload]),'visual_source_identity_or_detachment')
        _need(payload['action']=='CREATE' and payload['source_digest']==row['source_digest'] and payload['page_ref']==ref and payload['revision']==row['page_revision'],'visual_source_revision')
        _need(page['page_ref']==ref and page['page_record']['source_digest']==row['source_digest'] and page['integration_context']['page']['source_digest']==row['source_digest'] and not page['page_record'].get('source_mismatch') and fingerprint(layout)==row['layout_revision']==page['geometry']['layout_revision'] and page['integration_context']['revision']==row['page_revision'],'visual_current_page_identity')
        _need(proof['ledger_sha256']==self.sha and proof['ledger']==self.path.name and proof['scope']==row['scope'] and str(proof['index'])==str(row['index']),'visual_receipt_identity')
        for k in ('layout_revision','raw_ocr','ocr_words','ocr_bbox','image_file','image_sha256','printed_date','printed_clock','printed_direction'):
            _need(proof[k]==row[k],'visual_receipt_payload_changed')
        self._image(row)
        words={w['word_index']:w for w in layout['words']}
        _need(len(words)==len(layout['words']) and [words[i] for i in row['anchor']['word_indices']]==row['ocr_words'],'visual_receipt_words_changed')
        line,=row['anchor']['line_ids'];_need(candidate['line_id']==line and ids<=candidate_ids and all(words[i].get('line_id')==line for i in candidate_ids),'visual_candidate_region')
        union=[fn(float(words[i][k]) for i in candidate_ids) for k,fn in (('x0',min),('y0',min),('x1',max),('y1',max))]
        _need(len(candidate.get('bbox',[]))==4 and all(abs(float(a)-b)<=1e-5 for a,b in zip(candidate['bbox'],union)),'visual_candidate_bbox_changed')
        value=(row['printed_date'],row['printed_clock'],row['printed_direction'])
        _need(candidate['date']==value[0] and (not candidate.get('possible_clock_cores') or value[1] in candidate['possible_clock_cores']) and (not candidate.get('possible_direction') or candidate['possible_direction']==value[2]),'visual_candidate_value_conflict')
        changes=payload['changes'];_need(tuple(changes[k] for k in ('date','time','direction'))==value and changes['row_id']==row['row_id'],'visual_source_value_changed')
        revisions=[h for h in page.get('entity_revisions',[]) if h.get('revision_id')==payload['revision_id'] and h.get('status')=='active' and not h.get('conflict_reasons')]
        _need(len(revisions)==1,'visual_effective_revision_missing')
        h=revisions[0];_need(all(str(h.get('visual_proof',{}).get(k))==str(proof.get(k)) for k in ('ledger_sha256','scope','index')) and h.get('changes')==changes,'visual_effective_revision_changed')
        events=[e for e in page['entities'] if e['id']==h['effective_entity_id'] and e['type']=='event' and event_pairing_status(e)=='READY']
        _need(len(events)==1,'visual_effective_event_missing')
        e=events[0];attrs=event_attributes(e);_need(tuple(attrs[k] for k in ('date','time','direction'))==value and e['parent_id']==row['row_id'] and e['provenance']['origin']=='manual_integration' and e['provenance']['integration_id']==payload['revision_id'] and e.get('revision_ids')==[payload['revision_id']] and e.get('observed_position')==changes['position'],'visual_effective_event_changed')
        rows=[e for e in page['entities'] if e['id']==row['row_id'] and e['type']=='daily_row' and e['anchor'].get('layout_revision')==row['layout_revision'] and line in e['anchor'].get('line_ids',[]) and ids<=set(e['anchor'].get('word_indices',[]))]
        dates=[e for e in page['entities'] if e['id'] in row['verified_date_entity_ids'] and e['type']=='date' and e['parent_id']==row['row_id'] and e['value']['date']==value[0] and not e['value'].get('weekday_mismatch')]
        _need(len(rows)==len(dates)==1,'visual_daily_row_date_changed')
        for z in page['entities']:
            if z['id']==e['id'] or z['type']!='event' or z.get('excluded'):continue
            an=z.get('anchor') or {}
            _need(not ids.intersection(an.get('word_indices',[])),'visual_competing_physical_event')
            za=event_attributes(z)
            if z.get('parent_id')==row['row_id'] and tuple(za[k] for k in ('date','time','direction'))==value:
                _need(bool(an.get('word_indices')) and an.get('layout_revision')==row['layout_revision'],'visual_unbound_duplicate_same_row')
        geometry=self._geometry(row,layout,page)
        refined=refine_position({'spatial_anchor':dict(coordinate_space='pdf_rendered_normalized_top_left',boxes=[changes['position']['bbox']],point=None)},geometry)
        _need(refined is not None and set(refined['word_indices'])==ids,'visual_position_not_exact_token_set')
        # Entire candidate must be exactly the proven token region. A group
        # with an adjacent token remains HOLD rather than suppressing it.
        _need(ids==candidate_ids,'visual_candidate_extra_unverified_tokens')
        return dict(disposition='EXACT_VISUAL_RECEIPT_COVERED',covered=True,priority='NONE',event_ids=[e['id']],source_id=source['id'],revision_id=payload['revision_id'],ledger_sha256=self.sha,word_indices=sorted(ids))

    def classify(self,lot,ref,layout,page,candidate,sources,detached=()):
        """Only explicit active source+trusted ledger can extend physical dedup."""
        matched=[]
        for source in sources:
            try:
                payload=json.loads(source['payload']) if isinstance(source['payload'],str) else source['payload'];proof=payload.get('visual_proof',{})
                if proof.get('ledger_sha256')!=self.sha:continue
                row=self.rows.get((lot,ref,proof.get('scope'),str(proof.get('index'))))
                if row is None or not set(row['anchor']['word_indices']).intersection(candidate.get('word_indices',[])):continue
                matched.append((row,source,payload,proof))
            except (TypeError,KeyError,ValueError):continue
        if not matched:return None
        if len(matched)!=1:return dict(disposition='HOLD_VISUAL_RECEIPT',covered=False,priority='HOLD',reason='visual_source_not_unique')
        try:return self._verify(*matched[0],layout,page,candidate,set(detached))
        except (ValueError,TypeError,KeyError,IndexError,OSError) as exc:
            return dict(disposition='HOLD_VISUAL_RECEIPT',covered=False,priority='HOLD',reason=str(exc) if isinstance(exc,ValueError) and str(exc).startswith('visual_') else type(exc).__name__)
