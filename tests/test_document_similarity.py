import numpy as np
from core.tools.document_similarity_features import layout_features,visual_features,density_groups,unit
from core.tools.document_similarity_report import group_report
from core.tools.document_similarity_inputs import sample_indices


def page(text,offset=0):
    return {'width':100,'height':100,'words':[
        dict(text=text,x0=10+offset,y0=5+i*5,x1=20+offset,y1=9+i*5) for i in range(12)]}


def test_anonymous_layout_features():
    a,aa=layout_features(page('Alice')); b,bb=layout_features(page('Maria'))
    np.testing.assert_array_equal(a,b);np.testing.assert_array_equal(aa,bb)
    c,_=layout_features(page('Maria',50))
    assert np.linalg.norm(a-c)>.5
    assert layout_features({'width':100,'height':100,'words':[]})==(None,None)
    assert visual_features(np.full((100,100),255,np.uint8)) is None


def test_density_unknown_and_group_export():
    rng=np.random.default_rng(42)
    a=[unit(np.array([1.,0.,0.])+rng.normal(0,.01,3)) for _ in range(7)]
    b=[unit(np.array([0.,1.,0.])+rng.normal(0,.01,3)) for _ in range(7)]
    x=a+b+[unit([0,0,1])]
    labels=density_groups(x,min_group=5,radius=.2)
    assert len(set(labels[:7]))==1 and len(set(labels[7:14]))==1
    assert labels[0]!=labels[7] and labels[-1]==-1
    records=[dict(lot='L'+str(i%2),page_ref=str(i),doc='D'+str(i//2),layout_revision='l',source_digest='s',parser_fingerprint='p',state='READY',gaps=0,ai_missing=0) for i in range(16)]
    r,g=group_report(records,dict(enumerate(x)),'layout',.2,5)
    assert (r['clusters'],r['noise'],r['unknown'])==(2,1,1)
    assert len(g)==2 and sum(len(y['pages']) for y in g)==14
    assert len(sample_indices(records,2))==4

def test_duplicate_features_do_not_fragment():
    labels=density_groups(np.tile([1.,0.,0.],(100,1)),min_group=5,radius=.2)
    assert len(set(labels))==1 and labels[0]>=0

def test_feature_cache_verifies_layout_revision(tmp_path):
    import json
    from core.pipeline.fingerprints import fingerprint
    from core.tools.document_similarity_inputs import collect
    lot='Block/Lot/artifacts'
    rel=f'runs/{lot}/documents/docs/a.json'
    path=tmp_path/rel;path.parent.mkdir(parents=True)
    layout=page('Example');layout['page_no']=1
    source={'source':{},'extraction':{'source_sha256':'test'},'layout':{'pages':[layout]}}
    path.write_text(json.dumps(source))
    r=dict(lot=lot,doc=rel,page_ref=rel+'#p1',page=1,layout_revision=fingerprint(layout),source_digest='test')
    cache=tmp_path/'features.sqlite'
    v,c=collect([r],tmp_path,cache,set())
    assert c['computed']==1 and v[0][0] is not None
    v,c=collect([r],tmp_path,cache,set())
    assert c['cache_hit']==1
    layout['words'][0]['x0']=3;path.write_text(json.dumps(source))
    v,c=collect([r],tmp_path,cache,set())
    assert c['unavailable']==1 and v=={}

def test_membership_sidecar(tmp_path):
    import sqlite3
    from core.tools.benchmark_storage import seal
    from core.tools.document_similarity_membership import build_membership
    r=dict(id='g1',members=['ref'],count=1,cohesion=.9)
    seal(tmp_path/'report.json',dict(schema='nursind.document_similarity.v1',workspace_revision=235,layout=dict(groups=[r],clusters=1)))
    page=dict(lot='lot',page_ref='ref',layout_revision='l',source_digest='s',parser_fingerprint='p',evidence={'centroid_similarity':.9})
    seal(tmp_path/'page-search.json',dict(schema='nursind.page_search.v1',workspace_revision=235,scope=dict(block='block',lots=['lot']),groups=[dict(id='g1',label='label',pages=[page])]))
    assert build_membership(tmp_path)==1
    assert build_membership(tmp_path)==1
    with sqlite3.connect(tmp_path/'membership.sqlite') as db:
        assert db.execute('select lot,page_ref,group_id from membership').fetchall()==[('lot','ref','g1')]
        assert db.execute("select value from metadata where key='workspace_revision'").fetchone()==('235',)
