import json
import sqlite3
import pytest
from core.workspace.delivery_state import describe_delivery,sql_state
from core.workspace.cluster_query import cluster_query
from test_cluster_query import fixture

@pytest.mark.parametrize('state,gap,counts,out',[
 ('READY',False,{},'READY'),('REVIEW_REQUIRED',False,{},'READY'),('REVIEW_REQUIRED',True,{'ai_not_recovered':3},'NEEDS_REVIEW'),
 ('BLOCKED',True,{'source_mismatch':1},'BLOCKED'),('EXCLUDED',False,{},'EXCLUDED'),('CLOSED_WITH_LIMITATIONS',False,{},'CLOSED_WITH_LIMITATIONS')])
def test_state_sql_and_python_same(state,gap,counts,out):
 row=dict(state=state,delivery_gap=gap,delivery_counts=counts)
 with sqlite3.connect(':memory:') as db:
  assert db.execute('SELECT '+sql_state('payload','stage')+' FROM (SELECT ? AS payload,? AS stage)',(json.dumps(row),'effective')).fetchone()[0]==out
 assert describe_delivery(row)['delivery_state']==out
 assert describe_delivery(row,'parsed')['delivery_state']=='NOT_EVALUATED'


def test_collection_delivery_filter_residual_parity():
 lots=['Blocco 1/A','Blocco 1/B','Blocco 1/C']
 def run(q):
  with sqlite3.connect(':memory:',uri=True) as db:
   fixture(db)
   for i,state,gap in [(0,'REVIEW_REQUIRED',False),(1,'REVIEW_REQUIRED',True),(2,'EXCLUDED',False),(3,'BLOCKED',True)]:
    row=json.loads(db.execute('SELECT payload FROM explorer_projection WHERE ref=?',(f'p{i}',)).fetchone()[0]);row.update(state=state,delivery_gap=gap,delivery_counts={'critical':1} if gap else {},operational_issues=[{'source':'review','kind':'critical','count':1}] if gap else [])
    db.execute('UPDATE explorer_projection SET payload=? WHERE ref=?',(json.dumps(row),f'p{i}'))
   return cluster_query(db,lots,q,236,None,'Blocco 1')
 actual=run({});assert actual['summary']['delivery_ready_pages']==1 and actual['summary']['functional_review_pages']==2
 assert run({'source':'review'})['total']==2
 assert run({'delivery_state':'READY'})['rows'][0]['delivery_reason']=='diagnostic_residual'
 assert run({'delivery_state':'NEEDS_REVIEW'})['total']==1
 assert run({'facets':'1'})['facets']['delivery_state']=={'BLOCKED':1,'EXCLUDED':1,'NEEDS_REVIEW':1,'READY':1}
