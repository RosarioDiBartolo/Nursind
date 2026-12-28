"""Read-only binding of Workspace spatial evidence to the exact source PDF.

The raw Extract layout may differ from the frozen parser input after an
approved OCR overlay. Neither is silently substituted for the other.
"""
import json
from math import isfinite
import zlib

from core.pipeline.fingerprints import fingerprint
from core.semantic.anchors import geometry
from core.tools.inspector_pdf import SourcePDFError

LAYOUT_SOURCES=('semantic','raw')


def raw_page_layout(payload, number):
    container=payload.get('layout')
    pages=container.get('pages') if isinstance(container,dict) else None
    if not isinstance(pages,list):
        return None
    matches=[p for p in pages if isinstance(p,dict) and str(p.get('page_no'))==str(number)]
    return matches[0] if len(matches)==1 else None


def _page_source(page,ref,number):
    if not isinstance(page,dict) or page.get('page_ref')!=ref:
        return None
    record=page.get('page_record'); integration=page.get('integration_context')
    context=integration.get('page') if isinstance(integration,dict) else None
    for item in (record,context):
        if (not isinstance(item,dict) or item.get('page_ref')!=ref or str(item.get('page_no'))!=str(number) or item.get('source_mismatch')):
            return None
    digest=record.get('source_digest')
    return digest if isinstance(digest,str) and digest and digest==context.get('source_digest') else None


def verify_page_source(payload, parsed, effective, ref, number):
    """Both canonical layers must refer to the same exact PDF and page."""
    extraction=payload.get('extraction')
    expected=extraction.get('source_sha256') if isinstance(extraction,dict) else None
    if not expected or any(_page_source(p,ref,number)!=expected for p in (parsed,effective)):
        raise SourcePDFError('source_pdf_hash_mismatch',409)
    return expected


def _context(page):
    integration=page.get('integration_context')
    return integration.get('spatial_context') if isinstance(integration,dict) else None


def frame_status(layout, geom=None):
    """Classify a layout before mapping pixel edges to a physical PDF."""
    if not isinstance(layout, dict) or layout.get('rotation_ccw') is None:
        return 'unknown'
    angle = layout['rotation_ccw']
    if type(angle) is not int or angle not in (0, 90, 180, 270):
        return 'unsupported'
    if any(layout.get(k) or (geom or {}).get(k) for k in
           ('ocr_deskew_degrees', 'deskew_angle', 'deskew_degrees', 'deskew')):
        return 'unsupported'
    if not all(type(layout.get(k)) in (int, float) and isfinite(layout[k]) and layout[k] > 0
               for k in ('width', 'height')):
        return 'unknown'
    if geom is not None and (geom.get('layout_revision') != fingerprint(layout) or
            any(geom.get(k) != layout[k] for k in ('width', 'height', 'rotation_ccw'))):
        return 'mismatch'
    return 'verified'


def verified_page_frame(page):
    layout = _context(page)
    record = page.get('page_record') or {}
    context = (page.get('integration_context') or {}).get('page') or {}
    return bool(frame_status(layout, page.get('geometry') or {}) == 'verified'
                and record.get('source_digest') and record['source_digest'] == context.get('source_digest')
                and not record.get('source_mismatch') and not context.get('source_mismatch')
                and record.get('page_no') and record['page_no'] == layout.get('page_no')
                and context.get('page_no', record['page_no']) == record['page_no'])


def _geometry_matches(layout,page,number,*,allow_unknown_rotation=False):
    if not isinstance(layout,dict) or str(layout.get('page_no'))!=str(number):
        return False
    status = frame_status(layout)
    if status != 'verified' and not (allow_unknown_rotation and layout.get('rotation_ccw') is None):
        return False
    return geometry(layout)==page.get('geometry')


def _frozen(page,number):
    layout=_context(page)
    return layout if _geometry_matches(layout,page,number) else None


def frozen_page_layout(payload,parsed,effective,ref,number):
    """Use frozen evidence; preserve exact legacy raw only when context is absent.

    This is not a fallback for a corrupted context. Older canonical pages may
    lack a spatial_context while retaining an exact hash-bound geometry. The
    same raw layout is admissible only if *both* layers prove its full hash,
    dimensions, source identity and known rotation, with no contradictory context.
    """
    verify_page_source(payload,parsed,effective,ref,number)
    contexts=[_context(p) for p in (parsed,effective)]
    a,b=(_frozen(p,number) for p in (parsed,effective))
    if a is not None and b is not None:
        return a if parsed['geometry']['layout_revision']==effective['geometry']['layout_revision'] else None
    if any(c and f is None for c,f in zip(contexts,(a,b))):
        return None  # nonempty invalid context is corruption, never raw fallback
    raw=raw_page_layout(payload,number)
    if raw is not None and all(_geometry_matches(raw,p,number) for p in (parsed,effective)):
        return raw  # both geometry hashes prove the exact raw representation
    return None


def _unknown_orientation(page,number):
    ctx=_context(page)
    return (isinstance(ctx,dict) and ctx.get('rotation_ccw') is None
            and _geometry_matches(ctx,page,number,allow_unknown_rotation=True))


def _display_angle(parsed, effective, number, workspace_path):
    """Resolve missing rotation for the Inspector only, keeping frozen anchor hashes."""
    layout = _context(parsed)
    if not isinstance(layout, dict) or layout != _context(effective) or layout.get('rotation_ccw') is not None:
        return None
    if not all(_unknown_orientation(page, number) for page in (parsed, effective)):
        return None
    if frame_status(dict(layout, rotation_ccw=0)) != 'verified':
        return None
    from core.workspace.inspector_orientation import display_angle
    return display_angle(workspace_path, parsed['page_record']['source_digest'], number, layout)


def view_layout(payload,parsed,effective,ref,number,source,*,workspace_path=None):
    """Return display layout, verified semantic layout, and provenance status."""
    if source not in LAYOUT_SOURCES:
        raise ValueError('Invalid layout source')
    frozen=frozen_page_layout(payload,parsed,effective,ref,number)
    raw=raw_page_layout(payload,number)
    angle = None
    if source == 'semantic' and frozen is None and workspace_path is not None:
        angle = _display_angle(parsed, effective, number, workspace_path)
    if angle is not None:
        # Only the display copy gets the angle. page_projection checks the original hash.
        original = _context(parsed)
        return dict(original, rotation_ccw=angle), original, dict(
            frame_status='verified', layout_revision=parsed['geometry']['layout_revision'],
            layout_source='semantic', semantic_layout_verified=True,
            raw_layout_matches_semantic=raw == original, semantic_layout_origin='verified_pdf_alignment')
    same=bool(frozen is not None and raw is not None and parsed['geometry']['layout_revision']==fingerprint(raw))
    origin=('frozen' if all(_context(p) for p in (parsed,effective)) else 'legacy_raw_verified') if frozen is not None else 'unverified'
    display = raw if source == 'raw' else frozen
    status = frame_status(display or _context(parsed))
    if status == 'verified' and (not frozen or (source == 'raw' and not same)):
        status = 'mismatch'
    binding = dict(frame_status=status, layout_revision=fingerprint(display) if display else None)
    if source=='raw':
        # Raw boxes are intentionally separate; semantic anchors may be drawn
        # only when raw is exactly the same verified frozen coordinate system.
        return raw or {},raw if same else {},{**binding,'layout_source':'raw','semantic_layout_verified':frozen is not None,'raw_layout_matches_semantic':same,'semantic_layout_origin':origin}
    return frozen or {},frozen or {},{**binding,'layout_source':'semantic' if frozen is not None else 'unverified',
        'semantic_layout_verified':frozen is not None,'raw_layout_matches_semantic':same,'semantic_layout_origin':origin}


def thumbnail_payload(workspace,lot,name,number,payload,source,orientation):
    """Select hash-bound rotation without requiring a current projection policy.

    A stale projection or missing semantic context cannot block the explicitly
    original PDF (or raw OCR view) after exact Parsed source verification. A
    provably absent/unknown orientation displays the original with an unknown
    header; contradictory frozen geometry is rejected in semantic OCR mode.
    """
    if source not in LAYOUT_SOURCES:
        raise SourcePDFError('invalid_layout_source',400)
    with workspace.transaction() as db:
        rows=list(db.execute("""SELECT p.ref,p.payload,d.payload FROM explorer_projection x
            JOIN pages p ON p.lot=x.lot AND p.ref=x.ref
            LEFT JOIN detail_projection d ON d.lot=p.lot AND d.ref=p.ref
            WHERE x.lot=? AND x.stage='parsed' AND json_extract(x.payload,'$.doc')=?
              AND p.number=?""",(lot,name,number)))
        if len(rows)!=1:raise SourcePDFError('page_unavailable',404)
        ref,parsed_raw,effective_raw=rows[0];parsed=json.loads(parsed_raw)
        extraction=payload.get('extraction');expected=extraction.get('source_sha256') if isinstance(extraction,dict) else None
        if not expected or _page_source(parsed,ref,number)!=expected:
            raise SourcePDFError('source_pdf_hash_mismatch',409)
        if source=='raw':
            # Raw view never needs to decompress or trust a semantic projection.
            display=raw_page_layout(payload,number) or {}
            status={'layout_source':'raw','semantic_layout_verified':False}
        else:
            display={};status={'layout_source':'unverified','semantic_layout_verified':False}
            try:
                effective=json.loads(zlib.decompress(effective_raw))['page'] if effective_raw else None
                if effective is not None:
                    display=frozen_page_layout(payload,parsed,effective,ref,number) or {}
                    if display:status={'layout_source':'semantic','semantic_layout_verified':True}
            except (TypeError,KeyError,ValueError,zlib.error,SourcePDFError):
                # Explicit original viewing only needs the exact Parsed PDF;
                # semantic OCR cannot guess geometry after a contradictory source.
                if orientation!='original':raise SourcePDFError('semantic_geometry_unverified',409) from None
                effective=None
            if not display and orientation=='ocr':
                pages=(parsed,effective) if effective is not None else (parsed,)
                absent=effective is None or all(not _context(p) for p in pages)
                unknown=all(_unknown_orientation(p,number) for p in pages)
                if not absent and not unknown:
                    raise SourcePDFError('semantic_geometry_unverified',409)
    # Identical PDF source/extraction metadata. An explicitly absent or unknown
    # semantic orientation renders the original raster, never raw rotation.
    return dict(payload,layout={'pages':[display] if display else []}),status
