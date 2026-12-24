"""Anonymous layout/visual features and bounded density clustering."""
import cv2
import numpy as np


def unit(a):
    a=np.asarray(a,dtype=np.float32).ravel()
    return a/max(float(np.linalg.norm(a)),1e-8)


def layout_features(page):
    w,h=page.get('width',0),page.get('height',0)
    if not w or not h: return None,None
    grid=np.zeros((24,16),np.float32)
    forms=np.zeros((6,4,8),np.float32)
    count=0
    for word in page.get('words',[]):
        try: x0,y0,x1,y1=[float(word[k])/d for k,d in zip(('x0','y0','x1','y1'),(w,h,w,h))]
        except (KeyError,ValueError,TypeError): continue
        if not (0<=x0<x1<=1.01 and 0<=y0<y1<=1.01): continue
        x=min(15,int((x0+x1)*8)); y=min(23,int((y0+y1)*12))
        grid[y,x]+=min(1,(x1-x0)*16)
        # Only coarse word shape, no characters, vocabulary, names, IDs or hashes.
        t=str(word.get('text',''))
        kind=0 if t.isalpha() else 1 if t.isdigit() else 2 if t.isalnum() else 3
        forms[y//4,x//4,kind*2+int(len(t)>4)]+=1
        count+=1
    if count<8: return None,None
    grid=np.sqrt(grid)
    aspect=unit([min(w/h,3),min(h/w,3)])
    layout=unit(np.concatenate([unit(grid),0.6*unit(grid.sum(0)),0.6*unit(grid.sum(1)),0.25*aspect]))
    return layout,unit(np.sqrt(forms))


def visual_features(gray):
    gray=np.asarray(gray)
    if gray.ndim!=2 or not gray.size: return None
    ink=(gray<190).astype(np.float32)
    if ink.mean()<.001: return None
    grid=cv2.resize(ink,(16,24),interpolation=cv2.INTER_AREA)
    lines=[]
    for kernel in ((max(5,gray.shape[1]//12),1),(1,max(5,gray.shape[0]//12))):
        mask=cv2.morphologyEx(ink,cv2.MORPH_OPEN,np.ones(kernel[::-1],np.uint8))
        lines.append(unit(cv2.resize(mask,(8,12),interpolation=cv2.INTER_AREA)))
    return unit(np.concatenate([unit(grid),.45*lines[0],.45*lines[1],.4*unit(grid.sum(0)),.4*unit(grid.sum(1))]))


def density_groups(features, *, neighbors=24, radius=.36, min_group=5):
    """Approximate core-neighbour density graph; not HDBSCAN.
    Fixed bounded locality rather than N² or a preset cluster count.
    """
    x=np.ascontiguousarray(features,dtype=np.float32); n=len(x)
    labels=np.full(n,-1,dtype=np.int32)
    if n<min_group:return labels
    k=min(n,neighbors+1)
    cv2.setRNGSeed(41)
    index=cv2.flann_Index(x,dict(algorithm=1,trees=4))
    ids,dist=index.knnSearch(x,k,params=dict(checks=64))
    good=[set(int(j) for j,d in zip(js,ds) if j!=i and d<=radius**2) for i,(js,ds) in enumerate(zip(ids,dist))]
    core=[len(s)>=min_group-1 for s in good]
    parent=list(range(n))
    def find(i):
        while parent[i]!=i:
            parent[i]=parent[parent[i]];i=parent[i]
        return i
    for i,ns in enumerate(good):
        if not core[i]:continue
        for j in ns:
            if core[j]:
                a,b=find(i),find(j)
                if a!=b: parent[max(a,b)]=min(a,b)
    for i in range(n):
        if core[i]: labels[i]=find(i)
        elif good[i]:
            for j in ids[i]:
                if j in good[i] and core[j]: labels[i]=find(j);break
    for label in np.unique(labels[labels>=0]):
        sub=np.flatnonzero(labels==label)
        if len(sub)<min_group: labels[sub]=-1
    return labels

