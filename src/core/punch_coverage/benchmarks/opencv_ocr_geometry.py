"""Image-only text-region detection and geometry for the isolated OCR benchmark."""
import cv2
import numpy as np
from core.punch_coverage.missing_token_geometry import _without_rules


def intersection(a,b):
    return max(0,min(a[2],b[2])-max(a[0],b[0]))*max(0,min(a[3],b[3])-max(a[1],b[1]))


def area(b):
    return (b[2]-b[0])*(b[3]-b[1])


def coverage(a,b):
    return intersection(a,b)/max(1,area(a))


def expand(box,pad,w,h):
    return [max(0,box[0]-pad),max(0,box[1]-pad),min(w,box[2]+pad),min(h,box[3]+pad)]


def box_polygon(b):
    return [[b[0],b[1]],[b[2],b[1]],[b[2],b[3]],[b[0],b[3]]]


def bbox(polygon):
    xs,ys=zip(*polygon)
    return [float(min(xs)),float(min(ys)),float(max(xs)),float(max(ys))]


def detect(gray,dpi):
    """Retain even single-character regions, no assumed dates, OCR or gold inputs.

    Suppress long rules only for geometry; recognition always sees original pixels.
    Merge shallow horizontal whitespace, then keep genuinely ink-bearing components.
    """
    h,w=gray.shape
    low,high,*_=cv2.minMaxLoc(gray)
    if low>=225 and high-low<=2:return [],['blank_raster']
    if high-low<35 or high<120:return [],['low_contrast']
    ink=_without_rules(gray,dpi)
    if cv2.countNonZero(ink)>.27*h*w:return [],['dense_residual']
    kernel=np.ones((max(1,round(dpi*.006)),max(2,round(dpi*.027))),np.uint8)
    grouped=cv2.morphologyEx(ink,cv2.MORPH_CLOSE,kernel)
    # A shallow dilation connects detached dots to glyphs without merging entire rows.
    grouped=cv2.dilate(grouped,np.ones((max(1,round(dpi*.006)),1),np.uint8))
    count,_,stats,_=cv2.connectedComponentsWithStats(grouped,connectivity=8)
    if count>12000:return [],['component_budget_exceeded']
    regions=[]
    for x,y,cw,ch,n in stats[1:].tolist():
        if ch<max(3,round(dpi*.015)) or ch>max(16,round(dpi*.35)):continue
        if cw<2 or cw>30*ch:continue
        if n<max(7,.09*cw*ch):continue
        box=[x,y,x+cw,y+ch]
        # Padding is applied separately for recognizer; keep tight detected bbox.
        regions.append(box)
    regions.sort(key=lambda b:(b[1],b[0]))
    limits=[]
    if len(regions)>1500:
        limits.append('region_budget_exceeded')
        regions=regions[:1500]
    return regions,limits


def normalize_box(b,w,h):
    return [b[0]/w,b[1]/h,b[2]/w,b[3]/h]


def source_box(b,w,h,angle):
    """Invert A's explicit CCW raster rotation, after deskew box restoration."""
    x0,y0,x1,y1=normalize_box(b,w,h)
    if angle==0:return [x0,y0,x1,y1]
    if angle==90:return [1-y1,x0,1-y0,x1]
    if angle==180:return [1-x1,1-y1,1-x0,1-y0]
    if angle==270:return [y0,1-x1,y1,1-x0]
    raise ValueError('unsupported_angle')
