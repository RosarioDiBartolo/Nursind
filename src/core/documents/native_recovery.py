"""Recover usable native text when the primary PDF layout decoder cannot read it."""
from core.documents.quality import score_text_quality, unmapped_glyph_ratio
from core.pdf import group_words_into_lines


def recover_native(page, mupdf_page, text, layout, threshold):
    if mupdf_page is None or unmapped_glyph_ratio(text) > 0.5:
        # A dominant unmapped font can look printable in the alternate PDF
        # decoder too. Preserve the explicit signal so raster OCR is requested.
        return text, layout
    if text.strip() and score_text_quality(text)['score'] >= threshold and '(cid:' not in text:
        return text, layout
    candidate = mupdf_page.get_text('text', sort=True)
    if not candidate.strip() or score_text_quality(candidate)['score'] < threshold:
        return text, layout
    if text.strip() and score_text_quality(candidate)['score'] <= score_text_quality(text)['score']:
        return text, layout
    # PyMuPDF coordinates are unrotated. Convert to the same upright PDF point
    # coordinate space and refuse mismatched crop/media geometry.
    if abs(mupdf_page.rect.width-page.width) > 1 or abs(mupdf_page.rect.height-page.height) > 1:
        return text, layout
    import pymupdf
    words = []
    for item in mupdf_page.get_text('words', sort=True):
        box = pymupdf.Rect(item[:4]) * mupdf_page.rotation_matrix
        if not item[4].strip() or box.is_empty:
            continue
        words.append(dict(text=item[4], word_index=len(words),
                          x0=round(box.x0+page.bbox[0],3), y0=round(box.y0+page.bbox[1],3),
                          x1=round(box.x1+page.bbox[0],3), y1=round(box.y1+page.bbox[1],3)))
    if not words:
        return text, layout
    return candidate, dict(page_no=page.page_number, width=page.width, height=page.height,
                           words=words, lines=group_words_into_lines(words,page_index=page.page_number,y_tolerance=3),
                           native_backend='pymupdf')
