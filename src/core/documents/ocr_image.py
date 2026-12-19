"""Raster preparation and reversible deskew in the upright PDF coordinate space."""

import math
from functools import lru_cache
from statistics import median

import numpy as np
from PIL import Image


@lru_cache(maxsize=1)
def require_opencv():
    import cv2
    # Extraction already parallelizes pages/documents across worker processes.
    cv2.setNumThreads(1)
    return cv2


def likely_sideways(image):
    """Cheap glyph-aspect preflight; it only triggers previews, never selects an angle."""
    cv2=require_opencv()
    gray=np.max(np.asarray(image.convert('RGB')),axis=2).astype(np.uint8)
    factor=min(1.,1600/max(gray.shape))
    if factor<1:
        gray=cv2.resize(gray,None,fx=factor,fy=factor,interpolation=cv2.INTER_AREA)
    _,ink=cv2.threshold(gray,150,255,cv2.THRESH_BINARY_INV)
    h,w=ink.shape
    horizontal=cv2.morphologyEx(ink,cv2.MORPH_OPEN,np.ones((1,max(35,w//15)),np.uint8))
    vertical=cv2.morphologyEx(ink,cv2.MORPH_OPEN,np.ones((max(35,h//15),1),np.uint8))
    ink=cv2.subtract(ink,cv2.bitwise_or(horizontal,vertical))
    _,_,stats,_=cv2.connectedComponentsWithStats(ink)
    glyphs=[(gw,gh) for _,_,gw,gh,area in stats[1:] if 3<=gw<=35 and 3<=gh<=35
            and 10<=area<=400 and area/(gw*gh)>.12]
    wide=sum(gw>gh*1.25 for gw,gh in glyphs)
    tall=sum(gh>gw*1.25 for gw,gh in glyphs)
    return wide>=40 and wide>2*max(1,tall)


def deskew(image):
    """Estimate small skew from multiple long, approximately horizontal strokes."""
    cv2=require_opencv()
    gray = np.asarray(image.convert('L'))
    scale = min(1.0, 1400 / max(gray.shape))
    small = cv2.resize(gray, None, fx=scale, fy=scale, interpolation=cv2.INTER_AREA) if scale < 1 else gray
    edges = cv2.Canny(small, 50, 150)
    length = max(30, round(small.shape[1] * .12))
    lines = cv2.HoughLinesP(edges, 1, np.pi / 1800, max(20, length // 2),
                            minLineLength=length, maxLineGap=max(5, length // 12))
    if lines is None:
        return image, None, 0.0
    angles = []
    for x0, y0, x1, y1 in np.asarray(lines).reshape(-1, 4):
        if x1 == x0:
            continue
        angle = math.degrees(math.atan((int(y1) - int(y0)) / (int(x1) - int(x0))))
        if abs(angle) <= 5:
            angles.append(angle)
    if len(angles) < 3:
        return image, None, 0.0
    angle = median(angles)
    if abs(angle) < .25 or sum(abs(a - angle) < .5 for a in angles) < max(3, len(angles) * .65):
        return image, None, 0.0
    matrix = cv2.getRotationMatrix2D((image.width / 2, image.height / 2), angle, 1)
    rotated = cv2.warpAffine(np.asarray(image.convert('RGB')), matrix, image.size,
                             flags=cv2.INTER_LINEAR, borderValue=(255, 255, 255))
    return Image.fromarray(rotated), cv2.invertAffineTransform(matrix), round(angle, 3)


def clean_raster(image, *, remove_rules=False):
    """Suppress dotted/colored backgrounds and isolated noise without changing geometry."""
    cv2=require_opencv()
    rgb = np.asarray(image.convert('RGB'))
    # A light colored scanner stripe should not become a dark gray glyph.
    gray = np.max(rgb, axis=2).astype(np.uint8)
    # Estimate slow illumination changes only when the page has uneven light.
    small=cv2.resize(gray,(max(1,image.width//32),max(1,image.height//32)),interpolation=cv2.INTER_AREA)
    if np.percentile(small,90)-np.percentile(small,10)>32:
        background=cv2.resize(cv2.GaussianBlur(small,(5,5),0),image.size,interpolation=cv2.INTER_LINEAR)
        gray=cv2.divide(gray,np.maximum(background,80),scale=245)
    # A thin dot-matrix print has little dark ink; median filtering can erase it.
    if np.count_nonzero(gray < 205)/gray.size > .045:
        gray = cv2.medianBlur(gray, 3)
    threshold, _ = cv2.threshold(gray, 0, 255, cv2.THRESH_BINARY | cv2.THRESH_OTSU)
    _, clean = cv2.threshold(gray, min(205, max(105, threshold)), 255, cv2.THRESH_BINARY)
    if remove_rules:
        ink = 255 - clean
        # Only long continuous lines; do not remove ordinary numeric strokes.
        h = cv2.morphologyEx(ink, cv2.MORPH_OPEN, np.ones((1, max(60, image.width // 3)), np.uint8))
        v = cv2.morphologyEx(ink, cv2.MORPH_OPEN, np.ones((max(75, image.height // 3), 1), np.uint8))
        clean = 255 - cv2.subtract(ink, cv2.bitwise_or(h, v))
    return Image.fromarray(clean)


def restore_boxes(layout, image_size, inverse, origin=(0, 0)):
    """Map all word/line boxes back to the unskewed source raster, retaining line IDs."""
    if inverse is None:
        return layout
    sx, sy = layout['width'] / image_size[0], layout['height'] / image_size[1]
    ox, oy = origin
    for word in layout['words']:
        points = np.array([[(x - ox) / sx, (y - oy) / sy, 1]
                           for x in (word['x0'], word['x1']) for y in (word['y0'], word['y1'])])
        points = points @ inverse.T
        points[:,0]=np.clip(points[:,0],0,image_size[0])
        points[:,1]=np.clip(points[:,1],0,image_size[1])
        word.update(x0=round(ox + points[:,0].min()*sx,3),x1=round(ox + points[:,0].max()*sx,3),
                    y0=round(oy + points[:,1].min()*sy,3),y1=round(oy + points[:,1].max()*sy,3))
    words = {w['word_index']: w for w in layout['words']}
    for line in layout['lines']:
        members = [words[i] for i in line['word_indices']]
        if members:
            for k, fn in (('x0', min), ('y0', min), ('x1', max), ('y1', max)):
                line[k] = fn(w[k] for w in members)
    return layout
