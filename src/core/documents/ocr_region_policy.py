"""Conservative raster evidence used only to avoid clearly redundant retries."""
from PIL import ImageDraw


def has_ink(image, box):
    """Only confidently white cells are skipped; rules/noise/ambiguous ink retry."""
    x0,y0,x1,y1=box
    if x1-x0<8 or y1-y0<8:
        return True
    with image.crop(box) as crop, crop.convert('L') as gray:
        return gray.getextrema()[0]<235


def reliable_movement_strip(strip, anchors, *, left, slope, sx, sy):
    """Require reliable anchors and white residual pixels outside their boxes.

    The affine strip is exactly the image the legacy path would re-read. Any
    unaccounted ink, including an opaque header, keeps that path available.
    """
    if not anchors or any(w.get('confidence',0)<90 for w in anchors):
        return False
    with strip.convert('L') as mask:
        draw=ImageDraw.Draw(mask)
        for w in anchors:
            xs=[(x-left-slope*y)*sx for x in (w['x0'],w['x1']) for y in (w['y0'],w['y1'])]
            draw.rectangle((min(xs)-1,w['y0']*sy-1,max(xs)+1,w['y1']*sy+1),fill=255)
        return mask.getextrema()[0]>=235
