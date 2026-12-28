"""Conservative source classification; OCR confidence never grants eligibility."""
from core.documents.quality import unmapped_glyph_ratio


def classify_source(native_text, extraction=None, *, source_bound=False):
    """Use actual source text and source-bound extraction routing, never a guess.

    None means no source evidence, not an empty text layer. Unreadable CID text
    requires the canonical extractor's explicit unmapped-glyph OCR route.
    Mixed native/image routing stays HOLD even if its OCR looks confident.
    """
    if not source_bound or native_text is None:
        return 'HOLD_UNKNOWN_ORIGIN'
    meta = extraction or {}
    if meta.get('error') or meta.get('ocr_reason')=='image_region_without_sufficient_text':
        return 'HOLD_MIXED_ORIGIN'
    text = native_text.strip()
    if not text:
        return 'ELIGIBLE_NO_NATIVE_TEXT'
    unmapped = unmapped_glyph_ratio(text)
    replacement_only = not text.replace('\ufffd','').strip()
    if unmapped or replacement_only:
        if ((unmapped>.5 or replacement_only) and meta.get('method')=='ocr'
                and meta.get('ocr_reason')=='unmapped_pdf_glyphs'):
            return 'ELIGIBLE_CID_OCR_PROVENANCE'
        return 'HOLD_CID_PROVENANCE_REQUIRED'
    if meta.get('method')=='ocr':
        return 'HOLD_MIXED_ORIGIN'
    return 'UNCHANGED_USABLE_NATIVE_TEXT'
