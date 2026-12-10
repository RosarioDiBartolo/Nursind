import test from 'node:test';
import assert from 'node:assert/strict';
import {legacyReviewRecords, saveAnnotation} from '../src/inspector-annotations.js';

test('legacy drafts preserve historical page revision and skip empty/invalid records', () => {
  const valid = JSON.stringify(['lot','doc',2,'original-revision']);
  const drafts = {[valid]:{status:'PARTIAL',note:'  original  '},
    [JSON.stringify(['lot','doc',3,'old'])]:{status:'COMPLETE'},
    [JSON.stringify(['lot','doc',4,'old'])]:{note:''},
    [JSON.stringify(['lot','doc',0,'old'])]:{note:'invalid'},
    malformed:{note:'invalid'}};
  const before=JSON.stringify(drafts);
  const records=legacyReviewRecords(drafts);
  assert.equal(records.length,2);
  assert.deepEqual(records[0],{note:'original',reference:{lot:'lot',document_id:'doc',page_no:2,
    layer:'page',overlay_id:'page',review_revision:'original-revision',review_status:'PARTIAL',origin:'legacy_local_review'}});
  assert.equal(records[1].note,'Revisione pagina: COMPLETE');
  assert.equal(JSON.stringify(drafts),before);
  assert.deepEqual(legacyReviewRecords(drafts),records);
});

test('annotation save opts into idempotence for import', async t => {
  let request;
  t.mock.method(globalThis,'fetch',async (url,options)=>{
    request={url,options};return {ok:true,json:async()=>({id:'saved'})};
  });
  const result=await saveAnnotation('note',{lot:'lot'},{idempotent:true});
  assert.equal(result.id,'saved');
  assert.equal(request.url,'/api/annotations');
  assert.equal(request.options.method,'POST');
  assert.deepEqual(JSON.parse(request.options.body),{note:'note',reference:{lot:'lot'},idempotent:true});
});
