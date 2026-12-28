"""Opt-in, evidence-preserving layout proposals; never mutate published OCR."""
from copy import deepcopy
import re

from core.documents.movement_cells import mark_blank_date_cells
from core.events.extraction.parsers.structural_rows import daily_header
from core.pipeline.fingerprints import fingerprint


def prepare_layout(layout, image=None):
    """Return a detached proposal and receipts. Raster must match the layout frame.

    This function is deliberately absent from the operational extraction path.
    Callers verify PDF identity/rotation before supplying a raster.
    """
    result = deepcopy(layout)
    words = result.get('words', [])
    receipts = []
    if image is not None:
        probe = deepcopy(result)
        for word in probe['words']:
            word.pop('blank_date_cell', None)
            fused = re.fullmatch(r'ora\s*:\s*((?:[01]?\d|2[0-3])[:.][0-5]\d)', word['text'], re.I)
            if fused:
                # Only the probe text changes; original token and box survive.
                word['text'] = fused[1]
        mark_blank_date_cells(image, probe)
        for word, checked in zip(words, probe['words']):
            word.pop('blank_date_cell', None)
            if 'blank_date_cell' in checked:
                word['blank_date_cell'] = checked['blank_date_cell']
                receipts.append(dict(kind='date_cell_pixels', word_indices=[word['word_index']],
                                     blank=checked['blank_date_cell']))
    by_id = {w['word_index']: w for w in words}
    candidates = []
    for line in result.get('lines', []):
        raw = line.get('text', '')
        stripped = re.sub(r'^\s*[|!]+\s*', '', raw)
        header = daily_header(stripped)
        tokens = [by_id[i] for i in line.get('word_indices', []) if i in by_id]
        if (raw != stripped and header and header[1] and tokens
                and re.search(r'(?<!\w)[EU]\s*\d', stripped, re.I)):
            candidates.append((line, tokens, stripped, header))
    # A border alone is not a date. Require at least two distinct printed
    # day/weekday rows in the same narrow physical lane.
    if len({x[3][0] for x in candidates}) >= 2:
        lefts = [min(w['x0'] for w in tokens) for _, tokens, _, _ in candidates]
        heights = [w['y1'] - w['y0'] for _, tokens, _, _ in candidates for w in tokens]
        if heights and min(heights) > 0 and max(lefts) - min(lefts) <= min(heights):
            for line, tokens, stripped, _ in candidates:
                line['text'] = stripped
                # Keep indices/geometry stable, including the border token.
                for word in tokens:
                    cleaned = re.sub(r'^\s*[|!]+\s*', '', word['text'])
                    word['text'] = cleaned
                    if cleaned:
                        break
                receipts.append(dict(kind='printed_day_after_border', line_id=line['line_id'],
                                     word_indices=[w['word_index'] for w in tokens]))
    return result, dict(before=fingerprint(layout), after=fingerprint(result), changes=receipts)
