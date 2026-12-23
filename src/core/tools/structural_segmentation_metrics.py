"""One-to-one geometry matching with coverage-aware metrics."""
KINDS=('region','row','column','cell')


def iou(a,b):
    x0,y0,x1,y1=a; u0,v0,u1,v1=b
    overlap=max(0,min(x1,u1)-max(x0,u0))*max(0,min(y1,v1)-max(y0,v0))
    union=(x1-x0)*(y1-y0)+(u1-u0)*(v1-v0)-overlap
    return overlap/union if union else 0.


def counts(predicted, reference, threshold):
    matched={}
    edges=[sorted(((iou(g['bbox'],p['bbox']),j) for j,p in enumerate(predicted)),reverse=True) for g in reference]
    edges=[[j for score,j in row if score>=threshold] for row in edges]
    def assign(i,seen):
        for j in edges[i]:
            if j in seen: continue
            seen.add(j)
            if j not in matched or assign(matched[j],seen):
                matched[j]=i; return True
        return False
    for i in range(len(reference)): assign(i,set())
    return dict(tp=len(matched),predicted=len(predicted),gold=len(reference))


def rates(c, complete):
    tp,p,g=c['tp'],c['predicted'],c['gold']
    p1=tp/p if p else (1. if not g else 0.)
    r=tp/g if g else None
    f=2*p1*r/(p1+r) if r is not None and p1+r else (0. if r is not None else None)
    return dict(c,precision=p1 if complete else None,recall=r,f1=f if complete else None)


def score(predicted, section, threshold=.5):
    if not section or section['verification']!='verified' or section['coverage']=='not_annotated': return None
    complete=section['coverage']=='complete'
    return {k:rates(counts([p for p in predicted if p['kind']==k],[g for g in section['items'] if g['kind']==k],threshold),complete) for k in KINDS}
