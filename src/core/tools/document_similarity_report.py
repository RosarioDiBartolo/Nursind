"""Similarity reports and Explorer-compatible groups, independent from status labels."""
from collections import Counter,defaultdict
import numpy as np
from core.pipeline.fingerprints import fingerprint
from core.tools.document_similarity_features import density_groups,unit


def group_report(records,features,mode,radius,min_group):
    indices=sorted(features)
    x=np.asarray([features[i] for i in indices],dtype=np.float32)
    labels=density_groups(x,radius=radius,min_group=min_group) if len(x) else []
    buckets=defaultdict(list)
    for j,label in enumerate(labels): buckets[int(label)].append(j)
    unknown=[i for i in range(len(records)) if i not in features]
    groups=[];actions=[];docs=defaultdict(Counter)
    for label,js in sorted(buckets.items(),key=lambda item:(item[0]<0,-len(item[1]),item[0])):
        members=[indices[j] for j in js]; centroid=unit(x[js].mean(0))
        scores=np.clip(x[js]@centroid,0,1)
        ident='noise' if label<0 else 'group-'+fingerprint([mode,records[members[0]]['page_ref']])[:12]
        representatives=[records[members[j]]['page_ref'] for j in np.argsort(-scores)[:5]] if label>=0 else []
        items=[records[i] for i in members]
        for r in items: docs[r['doc']][ident]+=1
        groups.append(dict(id=ident,count=len(items),representatives=representatives,
                           cohesion=round(float(scores.mean()),4) if label>=0 else None,
                           lots=dict(Counter(r['lot'] for r in items)),states=dict(Counter(str(r['state']) for r in items)),
                           open_gaps=sum(r['gaps'] or 0 for r in items),ai_missing=sum(r['ai_missing'] or 0 for r in items),
                           members=[r['page_ref'] for r in items]))
        if label<0:continue
        pages=[]
        for r,s in zip(items,scores):
            page={k:r[k] for k in ('lot','page_ref','layout_revision','source_digest','parser_fingerprint')}
            if all(isinstance(v,str) and v for v in page.values()):
                page['evidence']={'centroid_similarity':round(float(s),4)}
                pages.append(page)
        if pages:actions.append(dict(id=ident,label=f'{mode} {ident} ({len(items)})',status='suspected',
            query=dict(language='python',text='document_similarity.py density graph',parameters=dict(mode=mode,radius=radius,min_group=min_group)),pages=pages))
    return dict(method=mode,available=len(indices),unknown=len(unknown),unknown_members=[records[i]['page_ref'] for i in unknown],
                noise=len(buckets.get(-1,[])),clusters=sum(g['id']!='noise' for g in groups),groups=groups,
                documents=[dict(doc=k,groups=dict(v),mixed=sum(x!='noise' for x in v)>1) for k,v in sorted(docs.items())]),actions


def comparable(records,vectors,selected,radius,min_group):
    indices=[i for i in sorted(selected) if i in vectors and all(v is not None for v in vectors[i])]
    subset=[records[i] for i in indices]
    methods={m:{} for m in ('visual','layout','hybrid')}
    for j,i in enumerate(indices):
        layout,forms,vis=vectors[i]
        methods['visual'][j]=vis;methods['layout'][j]=layout
        methods['hybrid'][j]=unit(np.concatenate([layout,vis,.35*forms]))
    return dict(requested=len(selected),common=len(indices),methods={m:group_report(subset,v,m,radius,min_group)[0] for m,v in methods.items()})
