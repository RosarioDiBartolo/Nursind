import json
import sqlite3
import pytest
from core.workspace.delivery_state import describe_delivery
from core.workspace.cluster_query import cluster_query
from test_cluster_query import fixture

def test_missing_state_is_unavailable():
 row=dict(state='READY',delivery_gap=False)
 assert describe_delivery(row,'effective')['delivery_state'] is None
 assert not describe_delivery(row,'effective')['operational_queue_eligible']


def test_collection_delivery_filter_residual_parity():
 lots=['Blocco 1/A','Blocco 1/B','Blocco 1/C']
 def run(q):
  with sqlite3.connect(':memory:',uri=True) as db:
   fixture(db)
   for i,state,gap in [(0,'REVIEW_REQUIRED',False),(1,'REVIEW_REQUIRED',True),(2,'EXCLUDED',False),(3,'BLOCKED',True)]:
    row=json.loads(db.execute('SELECT payload FROM explorer_projection WHERE ref=?',(f'p{i}',)).fetchone()[0]);row.update(state=state,delivery_gap=gap,delivery_counts={'critical':1} if gap else {},operational_issues=[{'source':'review','kind':'critical','count':1}] if gap else [])
    row.update(page_state_policy='nursind.page_state.v2',page_state_stage='effective',
        page_state='READY' if i==0 else state,coverage_basis='user_attested',
        diagnostic_only=False,operational_queue_eligible=gap,
        page_state_reason=['diagnostic_residual','operational_gap','not_attendance','technical_block'][i])
    db.execute('UPDATE explorer_projection SET payload=? WHERE ref=?',(json.dumps(row),f'p{i}'))
   return cluster_query(db,lots,q,236,None,'Blocco 1')
 actual=run({});assert actual['summary']['delivery_ready_pages']==1 and actual['summary']['functional_review_pages']==1
 assert run({'source':'review'})['total']==2
 assert run({'delivery_state':'READY'})['rows'][0]['delivery_reason']=='diagnostic_residual'
 with pytest.raises(ValueError):run({'delivery_state':'NEEDS_REVIEW'})
 assert run({'delivery_state':'REVIEW_REQUIRED'})['total']==1
 assert run({'facets':'1'})['facets']['delivery_state']=={'BLOCKED':1,'EXCLUDED':1,'REVIEW_REQUIRED':1,'READY':1}
