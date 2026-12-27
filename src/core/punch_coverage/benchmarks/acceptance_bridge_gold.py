"""Independent annotation sealing and post-seal omission adjudication.

This path never reads a detector or candidate packet.
"""
from collections import Counter, defaultdict
import json
from pathlib import Path
from PIL import Image

from core.documents.pdf_sources import PDFSources
from core.pipeline.fingerprints import file_digest
from core.pipeline.progress import progress_operation
from core.punch_coverage.benchmarks.coverage_acceptance import SCHEMA, sealed, validate_seal, box_ok
from core.punch_coverage.benchmarks.metrics import LABELS, event_key
from core.punch_coverage.benchmarks.acceptance_bridge_candidate import keyed, need, validate_frozen, source_page, PDF_FRAME, BRIDGE


def load(p):return json.loads(Path(p).read_bytes())


def receipts(root,manifest):
    found=defaultdict(list)
    for path in sorted(Path(root).glob('*/receipt.json')):
        packet=load(path);validate_seal(packet)
        need(packet.get('manifest_id')==manifest['id'],'render_receipt_manifest_mismatch')
        for r in packet['records']:
            if r.get('status')=='RENDERED':found[r['sample_id']].append((r,path,packet['id']))
    return found


def annotation_rows(root,manifest):
    root=Path(root)
    for name in ('gold-a','gold-b','gold-c','challenge-annotation-checkpoints'):
        for path in sorted((root/name).glob('astra-*.json')):
            row=load(path);need(path.stem==row['sample_id'],'annotation_checkpoint_name_mismatch');yield row,path,None
    first=root/'blind-gold-299-304.json'
    if first.exists():
        packet=load(first);validate_seal(packet)
        need(packet.get('manifest_id')==manifest['id'] and packet.get('revision',manifest['revision'])==manifest['revision'],'annotation_packet_scope_mismatch')
        for row in packet['records']:yield row,first,packet['id']


def verified_row(row,sel,render,store):
    need(row['source_digest']==sel['source_digest'] and row['page_no']==sel['page_no'] and row.get('layout_revision',sel['layout_revision'])==sel['layout_revision'],'annotation_identity_mismatch')
    found=[(r,p,pid) for r,p,pid in render if r['raster_sha256']==row.get('raster_sha256') and r['source_digest']==sel['source_digest'] and r['page_no']==sel['page_no']]
    need(found,'annotation_missing_render_receipt')
    r,path,pid=found[0];png=path.parent/f"{sel['sample_id']}.png"
    need(png.is_file() and not png.is_symlink() and file_digest(png)==r['raster_sha256'],'annotation_raster_digest_mismatch')
    with Image.open(png) as im:need(im.size==(r['width'],r['height']),'annotation_raster_dimensions_mismatch')
    pdf_frame=source_page(sel,store)
    need(pdf_frame is not None,'annotation_source_unverified')
    w,h,rotation=pdf_frame
    need(r['pdf_rotation']==rotation and abs(r['width']-3*w)<=2 and abs(r['height']-3*h)<=2,'annotation_render_frame_mismatch')
    need(row['label_status'] in LABELS and isinstance(row.get('events'),list),'invalid_annotation_label')
    for e in [*row['events'],*row.get('printed_midnight_markers',[])]:
        event_key(e)
        need(e.get('bbox') is None or box_ok(e['bbox']),'invalid_annotation_bbox')
    need(all(event_key(e)[1] in ('00:00','24:00') for e in row.get('printed_midnight_markers',[])),'invalid_annotation_marker')
    # Missing positions remain null. Any contradiction is an explicit unknown, never a complete label.
    result=dict(row,layout_revision=sel['layout_revision'],coordinate_frame=PDF_FRAME,pdf_rotation=rotation,raster_dimensions=[r['width'],r['height']],render_receipt_id=pid,render_receipt_sha256=file_digest(path),omission_boxes=[])
    if (row['label_status'] in ('complete_readable','nonattendance_confirmed') and row.get('unreadable_regions')) or (row['label_status']=='nonattendance_confirmed' and row['events']):
        result.update(original_label_status=row['label_status'],label_status='uncertain',annotation_limitation='contradictory_reference')
    return result


def seal_annotations(manifest,root,sources,*,annotations_finished=False):
    need(annotations_finished,'annotations_finished_confirmation_required')
    validate_seal(manifest);selected=keyed(manifest);store=PDFSources(sources);rows={}
    with progress_operation('Acceptance gold | verify sealed raster receipts') as progress:
        render=receipts(root,manifest)
        progress.phase('Acceptance gold | verify completed independent annotations',total=len(selected))
        for row,path,packet_id in annotation_rows(root,manifest):
            sid=row['sample_id'];need(sid in selected and sid not in rows,'duplicate_or_unexpected_annotation')
            r=verified_row(row,selected[sid],render[sid],store);r.update(annotation_sha256=file_digest(path),annotation_packet_id=packet_id)
            rows[sid]=r;progress.advance()
        progress.finish(details=f'verified={len(rows)}/{len(selected)} | unannotated={len(selected)-len(rows)}')
    return sealed(dict(schema=SCHEMA,bridge=BRIDGE,bridge_producer=file_digest(Path(__file__)),mode='INDEPENDENT_ANNOTATIONS_SEALED',manifest_id=manifest['id'],revision=manifest['revision'],records=[rows[sid] for sid in selected if sid in rows],missing_sample_ids=[sid for sid in selected if sid not in rows],counts=dict(Counter(r['label_status'] for r in rows.values())),publication='none'))


def omitted_boxes(gold,baseline):
    """Semantic multiset omission counts are certain; duplicate physical attribution may not be."""
    counts=Counter();boxes=[]
    if gold['label_status']=='uncertain' or baseline.get('status')!='FROZEN':return boxes,dict(unadjudicated=True)
    known=Counter(event_key(e) for e in baseline['stages']['effective']['events'])
    printed=defaultdict(list)
    for e in gold['events']:printed[event_key(e)].append(e)
    for key,occurrences in printed.items():
        missing=max(0,len(occurrences)-known[key]);counts['semantic_missing']+=missing
        if not missing:continue
        if known[key]>0:
            # Some physically indistinguishable duplicate values are represented.
            counts['ambiguous_occurrence_attribution']+=missing;continue
        duplicate_boxes=Counter(tuple(e['bbox']) for e in occurrences if e.get('bbox') is not None)
        for e in occurrences:
            if e.get('bbox') is None:counts['missing_physical_bbox']+=1;continue
            box=tuple(e['bbox']);need(box_ok(box),'invalid_gold_box')
            if duplicate_boxes[box]>1:counts['ambiguous_occurrence_attribution']+=1;continue
            boxes.append(list(box));counts['localized_gold']+=1
    # Repeated identical boxes across different printed values also cannot
    # support one-to-one physical attribution.
    repeats=Counter(tuple(b) for b in boxes)
    ambiguous=sum(n for n in repeats.values() if n>1)
    if ambiguous:
        boxes=[b for b in boxes if repeats[tuple(b)]==1];counts['localized_gold']-=ambiguous;counts['ambiguous_occurrence_attribution']+=ambiguous
    return boxes,dict(counts)


def adjudicate(manifest,baseline,raw_gold):
    selected,old=validate_frozen(manifest,baseline);validate_seal(raw_gold)
    need(raw_gold['manifest_id']==manifest['id'] and raw_gold['revision']==manifest['revision'] and raw_gold['mode']=='INDEPENDENT_ANNOTATIONS_SEALED','raw_gold_scope_mismatch')
    gold=keyed(raw_gold);need(set(gold)<=set(selected),'unexpected_annotation')
    rows=[];counts=Counter()
    with progress_operation('Acceptance gold | adjudicate omissions against sealed baseline',total=len(gold)) as progress:
        for sid,g in gold.items():
            need(all(g[k]==selected[sid][k] for k in ('source_digest','page_no','layout_revision')) and g['coordinate_frame']==PDF_FRAME,'gold_identity_mismatch')
            boxes,c=omitted_boxes(g,old[sid]);counts.update(c);rows.append(dict(g,omission_boxes=boxes,physical_attribution=c));progress.advance()
        progress.finish(details=f'adjudicated labels={len(rows)} | missing semantic/physical counts={dict(counts)}')
    return sealed(dict(schema=SCHEMA,bridge=BRIDGE,bridge_producer=file_digest(Path(__file__)),mode='GOLD_ADJUDICATED',manifest_id=manifest['id'],revision=manifest['revision'],raw_gold_id=raw_gold['id'],baseline_id=baseline['id'],records=rows,counts=dict(counts),missing_sample_ids=raw_gold['missing_sample_ids'],publication='none'))
