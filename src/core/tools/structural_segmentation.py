"""Deterministic geometry proposals, without OCR or learned models."""
import cv2
import numpy as np

METHODS=('S1_morphology','S2_projection_components','S3_hybrid')


def bands(mask, min_width=1):
    edges=np.flatnonzero(np.diff(np.r_[False,mask,False]))
    return [(int(a),int(b)) for a,b in zip(edges[::2],edges[1::2]) if b-a>=min_width]


def binary(gray):
    return cv2.threshold(gray,0,255,cv2.THRESH_BINARY_INV|cv2.THRESH_OTSU)[1]


def lines(ink):
    h,w=ink.shape
    horizontal=cv2.morphologyEx(ink,cv2.MORPH_OPEN,np.ones((1,max(15,w//30)),np.uint8))
    vertical=cv2.morphologyEx(ink,cv2.MORPH_OPEN,np.ones((max(15,h//35),1),np.uint8))
    return horizontal,vertical


def ruled_regions(ink):
    h,w=ink.shape; horizontal,vertical=lines(ink)
    merged=cv2.dilate(horizontal|vertical,np.ones((3,3),np.uint8))
    _,_,stats,_=cv2.connectedComponentsWithStats(merged)
    result=[]
    for x,y,bw,bh,_ in stats[1:]:
        if bw<w*.12 or bh<h*.06: continue
        ys=bands(np.count_nonzero(horizontal[y:y+bh,x:x+bw],axis=1)>bw*.22)
        xs=bands(np.count_nonzero(vertical[y:y+bh,x:x+bw],axis=0)>bh*.22)
        y_edges=[y+(a+b)//2 for a,b in ys]; x_edges=[x+(a+b)//2 for a,b in xs]
        if len(y_edges)>=3 and len(x_edges)>=3: result.append((x_edges,y_edges))
    return result


def projection_region(ink, remove_lines=True):
    h,w=ink.shape
    if remove_lines:
        hor,ver=lines(ink); ink=ink & cv2.bitwise_not(hor|ver)
    _,_,stats,_=cv2.connectedComponentsWithStats(ink)
    clean=np.zeros_like(ink)
    for x,y,bw,bh,area in stats[1:]:
        if 3<=area and 2<=bh<=h*.06 and 1<=bw<=w*.15:
            clean[y:y+bh,x:x+bw]=ink[y:y+bh,x:x+bw]
    ys,xs=np.where(clean>0)
    if not len(xs): return []
    x0,x1,y0,y1=int(xs.min()),int(xs.max()+1),int(ys.min()),int(ys.max()+1)
    row_bands=bands(np.count_nonzero(clean[:,x0:x1],axis=1)>=max(2,w//400),2)
    if len(row_bands)<2: return []
    # Column separators are gaps persisting over most row bands, not isolated letters.
    occurrence=np.zeros(w,dtype=np.int32)
    for a,b in row_bands:
        present=np.any(clean[a:b,:],axis=0).astype(np.uint8)
        present=cv2.morphologyEx(present.reshape(1,-1),cv2.MORPH_CLOSE,np.ones((1,max(3,w//100)),np.uint8))[0]
        occurrence+=present
    gaps=bands(occurrence[x0:x1] <= len(row_bands)*.12,max(5,w//110))
    x_edges=[x0]+[x0+(a+b)//2 for a,b in gaps if a>0 and b<x1-x0]+[x1]
    y_edges=[y0]+[(a[1]+b[0])//2 for a,b in zip(row_bands,row_bands[1:])]+[y1]
    return [(x_edges,y_edges)] if len(x_edges)>=3 else []


def hybrid_regions(ink):
    complete=ruled_regions(ink)
    if complete: return complete
    proposals=projection_region(ink)
    horizontal,vertical=lines(ink)
    result=[]
    for xs,ys in proposals:
        x0,x1,y0,y1=xs[0],xs[-1],ys[0],ys[-1]
        # Snap repeated text bands to nearby partial rules. Preserve a proposed
        # boundary when no sufficiently long ruling supports an alternative.
        xb=bands(np.count_nonzero(vertical[y0:y1,x0:x1],axis=0)>(y1-y0)*.20)
        yb=bands(np.count_nonzero(horizontal[y0:y1,x0:x1],axis=1)>(x1-x0)*.20)
        def snap(edges, detected, origin):
            anchors=[origin+(a+b)//2 for a,b in detected]
            spacing=float(np.median(np.diff(edges)))
            actual=[min(anchors,key=lambda a:abs(a-e)) if anchors and min(abs(a-e) for a in anchors)<spacing*.33 else e for e in edges]
            return sorted(set(actual))
        result.append((snap(xs,xb,x0),snap(ys,yb,y0)))
    return result


def items_from_regions(regions, shape):
    h,w=shape; items=[]
    def add(kind, box, **links):
        ident=f'{kind}-{len(items)}'; x0,y0,x1,y1=map(int,box)
        items.append(dict(id=ident,kind=kind,bbox=[x0/w,y0/h,x1/w,y1/h],**links)); return ident
    for xs,ys in regions:
        xs=sorted(set(xs)); ys=sorted(set(ys))
        if len(xs)<3 or len(ys)<3 or len(xs)*len(ys)>20000: continue
        add('region',(xs[0],ys[0],xs[-1],ys[-1]))
        rows=[add('row',(xs[0],a,xs[-1],b)) for a,b in zip(ys,ys[1:])]
        cols=[add('column',(a,ys[0],b,ys[-1])) for a,b in zip(xs,xs[1:])]
        for row,y0,y1 in zip(rows,ys,ys[1:]):
            for col,x0,x1 in zip(cols,xs,xs[1:]): add('cell',(x0,y0,x1,y1),row_id=row,column_id=col)
    return items


def segment(gray, method):
    if gray.ndim!=2 or method not in METHODS: raise ValueError('Invalid raster or method')
    ink=binary(gray)
    if method==METHODS[0]: regions=ruled_regions(ink)
    elif method==METHODS[1]: regions=projection_region(ink)
    else:
        # Prefer observed rulings; in incomplete/borderless tables use repeated ink bands.
        regions=hybrid_regions(ink)
    return items_from_regions(regions,gray.shape)
