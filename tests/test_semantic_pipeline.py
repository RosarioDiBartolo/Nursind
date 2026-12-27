import csv
import json

import pytest
from core.events.extraction.stream_outputs import EventOutputWriter
from core.integration.service import snapshot, submit
from core.integration.validation import FIELDS
from core.pipeline.fingerprints import fingerprint
from core.semantic.parsing import publish_parsed
from core.semantic.merge import merge_integrations
from core.semantic.publication import generation, read_documents

REF = 'docs/card.json#p1'
DAY = '2020-11-12'


def publish(root, resolved=False, located=True, *, card='card', employee='Test', page_count=1, has_period=True,
            source_digest='test-digest', word_line_ids=False):
    layout = {'page_no':1,'width':100,'height':200,'rotation_ccw':0,
              'words':[{'word_index':10,'text':'12','x0':2,'y0':20,'x1':10,'y1':25},
                       {'word_index':20,'text':'E07:30','x0':20,'y0':20,'x1':40,'y1':25},
                       {'word_index':30,'text':'U14:00','x0':50,'y0':20,'x1':70,'y1':25}],
              'lines':[{'line_id':'l1','word_indices':[10,20,30],'text':'12 E07:30 U14:00',
                        'x0':2,'y0':20,'x1':70,'y1':25}]}
    if word_line_ids:
        for word in layout['words']:
            word['line_id'] = 'l1'
    source = {'source_file_id':card,'source_doc_json':f'docs/{card}.json','source_file_name':f'{card}.pdf','source_employee':employee}
    doc = root/'documents/docs'/f'{card}.json'
    doc.parent.mkdir(parents=True,exist_ok=True)
    layouts = [dict(layout, page_no=n) for n in range(1, page_count + 1)]
    doc.write_text(json.dumps({'layout':{'pages':layouts},'extraction':{'source_sha256':source_digest}}))
    with EventOutputWriter(root/'events','events.csv','pages.csv',versioned=True) as writer:
        for number, current_layout in enumerate(layouts, 1):
            ref = f'docs/{card}.json#p{number}'
            def event(kind,time,word):
                return {**source,'event_id':f'{ref}:{word}','event_ts':DAY+' '+time+':00','event_kind':kind,
                        'event_time_hhmm':time,'source_page_no':number,'source_line_id':'l1',
                        'source_event_ref':f'{ref}:line=l1:w{word}','parser_id':'explicit_punches'}
            events = [event('E','07:30',1)] + ([event('U','14:00',2)] if resolved else [])
            evidence = {'rows':[{'line_id':'l1','text':layout['lines'][0]['text'],'status':'matched'}],
                        'row_dates':[{'line_id':'l1','date':DAY,'day':12}],
                        'row_date_evidence':[{'line_id':'l1','date':DAY,'word_indices':[10]}],
                        'punches':[{'line_id':'l1','word_index':2,'page_word_index':30,'time':'14:00','direction':'U',
                                    'status':'matched' if resolved else 'unresolved','reason':'unmatched'}],
                        'uncertain':[],'validation':{'issues':[]}}
            if not has_period:
                events = []
                evidence['row_dates'] = [{'line_id':'l1','day':12}]
                evidence['row_date_evidence'] = [{'line_id':'l1','day':12,'word_indices':[10]}]
            if located:
                evidence['layout_revision'] = fingerprint(current_layout)
            page = {**source,'page_ref':ref,'page_no':number,'page_year':2020 if has_period else None,'page_month':11 if has_period else None,
                    'quality_state':'COMPLETE' if resolved else 'PARTIAL','events_extracted':len(events),
                    'quality_reasons':'unmatched_punch_candidates' if not resolved else '', '_evidence':evidence}
            writer.append(events,[page])
        writer.set_manifest({'run_id':'r','parser_version':'1','code_fingerprint':'code'})



def test_parse_merge_regression_and_supersession(tmp_path):
    publish(tmp_path)
    parsed = publish_parsed(tmp_path)
    page = next(read_documents(tmp_path,'parsed'))['pages'][0]
    event, = [e for e in page['entities'] if e['type']=='event']
    assert event['anchor']['word_indices']==[20]
    assert event['anchor']['boxes']==[[.2,.1,.4,.125]]
    assert event['provenance']['code_fingerprint']=='code'
    assert (generation(tmp_path,'parsed')/'events.csv').read_bytes() == (tmp_path/'events/events.csv').read_bytes()
    merge_integrations(tmp_path)
    assert (generation(tmp_path,'effective')/'events.csv').read_bytes() == (tmp_path/'events/events.csv').read_bytes()
    view, = snapshot(tmp_path)['pages']
    target = next(k for k,v in view['targets'].items() if v['kind']=='event')
    path = tmp_path/'proposal.csv'
    with path.open('w',newline='') as stream:
        writer=csv.DictWriter(stream,FIELDS); writer.writeheader(); writer.writerow(dict(page_ref=REF,revision=view['revision'],target=target,date=DAY,time='14:00',direction='U'))
    assert submit(tmp_path,path,ingest=True)['persisted']==1
    merged = merge_integrations(tmp_path)
    assert merge_integrations(tmp_path)==merged
    assert publish_parsed(tmp_path)==parsed
    effective = next(read_documents(tmp_path,'effective'))['pages'][0]
    events = [e for e in effective['entities'] if e['type']=='event']
    assert len(events)==2 and events[0]==event
    assert events[1]['provenance']['origin']=='ai_integration'
    assert events[1]['anchor']['word_indices']==[30]
    assert effective['quality']['effective_complete']
    assert next(g for g in effective['gaps'] if g['integration_target']==target)['status']=='RESOLVED'
    publish(tmp_path,resolved=True)
    with pytest.raises(ValueError,match='stale'):
        merge_integrations(tmp_path)
    publish_parsed(tmp_path); merge_integrations(tmp_path)
    report=json.loads((generation(tmp_path,'effective')/'merge_report.json').read_text())
    assert report['counts']=={'redundant':1}
    assert len([e for e in next(read_documents(tmp_path,'effective'))['pages'][0]['entities'] if e['type']=='event'])==2


def test_legacy_location_unknown(tmp_path):
    publish(tmp_path,located=False)
    publish_parsed(tmp_path)
    page=next(read_documents(tmp_path,'parsed'))['pages'][0]
    assert all(e['anchor']['method']=='none' for e in page['entities'])
    assert page['geometry']['layout_revision'] is None


def test_filter_effective_and_staleness(tmp_path):
    from core.semantic.downstream import filter_effective, current_filtered
    from core.semantic.delivery import delivery_sources
    publish(tmp_path); publish_parsed(tmp_path); merge_integrations(tmp_path)
    first = filter_effective(tmp_path)
    assert filter_effective(tmp_path)==first
    filtered = current_filtered(tmp_path)
    assert len(list(csv.DictReader((filtered/'events.cleaned.csv').open())))==1
    assert delivery_sources(tmp_path)['filtered']==filtered
    view, = snapshot(tmp_path)['pages']
    target = next(k for k,v in view['targets'].items() if v['kind']=='event')
    path = tmp_path/'proposal.csv'
    with path.open('w',newline='') as stream:
        writer=csv.DictWriter(stream,[*FIELDS,'point']); writer.writeheader(); writer.writerow(dict(page_ref=REF,revision=view['revision'],target=target,date=DAY,time='14:00',direction='U',point='[0.6,0.12]'))
    assert submit(tmp_path,path,ingest=True,origin='manual_integration')['persisted']==1
    with pytest.raises(ValueError,match='stale'):
        current_filtered(tmp_path)
    merge_integrations(tmp_path); filter_effective(tmp_path)
    events=[e for e in next(read_documents(tmp_path,'effective'))['pages'][0]['entities'] if e['type']=='event']
    assert events[1]['anchor']['point']==[0.6,0.12]
    assert events[1]['provenance']['origin']=='manual_integration'
    assert len(list(csv.DictReader((current_filtered(tmp_path)/'events.cleaned.csv').open())))==2


def test_failed_publication_preserves_previous_manifest(tmp_path, monkeypatch):
    import core.semantic.publication as publication
    publish(tmp_path); publish_parsed(tmp_path); merge_integrations(tmp_path)
    old = (tmp_path/'effective/run_manifest.json').read_bytes()
    docs=list(read_documents(tmp_path,'effective'))
    docs[0]['pages'][0]['quality']['changed']=True
    def fail(*args,**kwargs):
        raise OSError('simulated interruption')
    monkeypatch.setattr(publication,'write_rows_csv',fail)
    with pytest.raises(OSError,match='simulated'):
        publication.publish(tmp_path,'effective',docs,{'test':'different'})
    assert (tmp_path/'effective/run_manifest.json').read_bytes()==old


def test_viewer_anchor_mismatch_never_draws(tmp_path):
    from core.semantic.inspection import available_generations, page_projection
    publish(tmp_path); publish_parsed(tmp_path); merge_integrations(tmp_path)
    layout=json.loads((tmp_path/'documents/docs/card.json').read_bytes())['layout']['pages'][0]
    info=available_generations(tmp_path)
    good=page_projection(tmp_path,'docs/card.json',REF,layout,info)
    assert good['parsed']['layout_matches']
    assert any(o['bbox'] for o in good['parsed']['items'] if o['kind']=='semantic_event')
    layout['words'][0]['text']='changed'
    bad=page_projection(tmp_path,'docs/card.json',REF,layout,info)
    assert not bad['parsed']['layout_matches']
    assert all(not o['bbox'] and not o['point'] for o in bad['parsed']['items'])


def test_native_parse_documents_preserves_logical_parent(tmp_path):
    from core.config import load_pipeline_config
    from core.drive.text_extraction_csv import TEXT_EXTRACTION_COLUMNS
    from core.semantic.pipeline import run_parse
    from core.pipeline.fingerprints import fingerprint
    # A real structural engine, not a mocked parser publication.
    root=tmp_path/'artifacts'
    doc=root/'documents/docs/card.json';doc.parent.mkdir(parents=True)
    layout={'page_no':1,'width':595,'height':842,'words':[], 'lines':[]}
    for n, items in enumerate([[(10,'Giugno'),(50,'2024')],[(10,'17'),(28,'Lu'),(70,'E08:00'),(110,'U15:12')]]):
        indices=[]
        for x,t in items:
            i=len(layout['words']);indices.append(i)
            layout['words'].append(dict(word_index=i,text=t,x0=x,x1=x+10,y0=n*16,y1=n*16+12))
        layout['lines'].append(dict(line_id=f'p1_l{n}',text=' '.join(t for _,t in items),word_indices=indices))
    doc.write_text(json.dumps({'schema_version':1,'source':{'file_name':'card.pdf','file_id':'card'},
        'document':{'full_text':'\n'.join(l['text'] for l in layout['lines']),'page_count':1},
        'extraction':{'has_text_layer':True,'source_sha256':'test'},'layout':{'pages':[layout]}}))
    with (root/'documents/employee.csv').open('w',newline='') as stream:
        writer=csv.DictWriter(stream,TEXT_EXTRACTION_COLUMNS);writer.writeheader();writer.writerow(
            {'employee':'Test','file_id':'card','file_name':'card.pdf','doc_json':'docs/card.json','has_text_layer':'True'})
    config=tmp_path/'pipeline.json';config.write_text(json.dumps({'pipeline':{'base_output_dir':str(root)},'drive':{'root_id':'fake'}}))
    run_parse(load_pipeline_config(config),False)
    page=next(read_documents(root,'parsed'))['pages'][0]
    events=[e for e in page['entities'] if e['type']=='event']
    assert len(events)==2
    assert len({e['parent_id'] for e in events})==1
    assert all(e['anchor']['method']=='tokens' for e in events)
    assert page['geometry']['layout_revision']==fingerprint(layout)
    from core.pipeline.fingerprints import file_digest
    from core.semantic.source import current_parsed
    info = current_parsed(root)
    source = json.loads((root/'parsed/sources'/f"{info['generation']}.json").read_text())
    projected = generation(root,'parsed')/'events.csv'
    assert file_digest(projected) == source['file_digests']['events.csv']
    merge_integrations(root)
    assert (generation(root,'effective')/'events.csv').read_bytes() == projected.read_bytes()
    assert not (root/'events').exists()


def test_semantic_integration_uses_published_context(tmp_path, monkeypatch):
    import core.integration.service as service
    publish(tmp_path)
    publish_parsed(tmp_path)
    def forbidden(*args, **kwargs):
        raise AssertionError("legacy catalogue must not be used")
    monkeypatch.setattr(service, "catalogue", forbidden)
    view, = snapshot(tmp_path)["pages"]
    target = next(k for k, v in view["targets"].items() if v["kind"] == "event")
    path = tmp_path / "proposal.csv"
    with path.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, FIELDS)
        writer.writeheader()
        writer.writerow(dict(page_ref=REF, revision=view["revision"], target=target, date=DAY, time="14:00", direction="U"))
    result = submit(tmp_path, path, ingest=True, authorized=set())
    assert result["counts"] == {"PAGE_NOT_AUTHORIZED": 1}
    assert not (tmp_path / "integration/history.json").exists()
    assert submit(tmp_path, path, ingest=True, authorized={(REF, view["revision"])})["persisted"] == 1
    merge_integrations(tmp_path)
    publish(tmp_path, resolved=True)
    with pytest.raises(ValueError, match="stale"):
        submit(tmp_path, path, ingest=False)


def test_gap_alias_and_spatial_recovery(tmp_path):
    from core.semantic.gap_resolution import resolve_page, anchor_for
    publish(tmp_path); publish_parsed(tmp_path)
    page = next(read_documents(tmp_path,'parsed'))['pages'][0]
    view = page['integration_context']
    target = next(k for k,v in view['targets'].items() if v['kind']=='event')
    info = view['targets'][target]
    item = dict(kind='event', line=info['line'], target='new-event:alias:1', time='14:00', direction='U', date=DAY, status='active', proposal_id='alias', revision=view['revision'], evidence=info['evidence'])
    resolved, recovered = resolve_page(view, [], [item])
    assert target in resolved and recovered
    assert anchor_for(page,item).boxes
    item['time']='15:00'
    assert target not in resolve_page(view, [], [item])[0]
    item['revision']='old'
    assert anchor_for(page,item).method=='none'


def test_incremental_merge_reuses_documents_and_verifies_noop(tmp_path, monkeypatch):
    from core.semantic import merge, publication
    root = tmp_path / 'root'
    other = tmp_path / 'other'
    publish(root)
    publish(other, card='other', employee='Other')
    parsed = publish_parsed(root)
    publish_parsed(other)
    docs = list(read_documents(root, 'parsed')) + list(read_documents(other, 'parsed'))
    parsed = publication.publish(root, 'parsed', docs, {'parser_revision': parsed['parser_revision']})
    initial = merge_integrations(root)
    views = {v['page']['page_ref']: v for v in snapshot(root)['pages']}

    def add(ref):
        view = views[ref]
        target = next(k for k, v in view['targets'].items() if v['kind']=='event')
        path = root / 'proposal.csv'
        with path.open('w', newline='') as stream:
            writer = csv.DictWriter(stream, FIELDS)
            writer.writeheader()
            writer.writerow(dict(page_ref=ref, revision=view['revision'], target=target,
                                 date=DAY, time='14:00', direction='U'))
        assert submit(root, path, ingest=True)['persisted'] == 1

    materialized = []
    original = merge._materialize
    def counted(page, item):
        materialized.append(page['page_ref'])
        return original(page, item)
    monkeypatch.setattr(merge, '_materialize', counted)
    add(REF)
    first = merge_integrations(root)
    assert materialized == [REF]
    assert first['document_hashes']['docs/other.json'] == initial['document_hashes']['docs/other.json']
    add('docs/other.json#p1')
    second = merge_integrations(root)
    assert materialized == [REF, 'docs/other.json#p1']
    assert second['document_hashes']['docs/card.json'] == first['document_hashes']['docs/card.json']
    old_file = generation(root, 'effective', first)/'docs'/(fingerprint('docs/card.json')+'.json')
    new_file = generation(root, 'effective', second)/'docs'/old_file.name
    assert old_file.read_bytes() == new_file.read_bytes()
    history = json.loads((root/'integration/history.json').read_text())
    full, report, inputs, _, _ = merge.merge_documents(
        list(read_documents(root, 'parsed')), history, parsed=parsed)
    assert {d['document_id']: fingerprint(d) for d in full} == second['document_hashes']
    assert inputs == second['merge_inputs']
    assert json.loads((generation(root, 'effective')/'merge_report.json').read_text()) == report

    def forbidden(*args, **kwargs):
        pytest.fail('Unchanged merge must not decode canonical documents')
    monkeypatch.setattr(merge, 'read_documents', forbidden)
    assert merge_integrations(root) == second
    new_file.write_text('corrupted')
    with pytest.raises(ValueError, match='Corrupt completed'):
        merge_integrations(root)


def test_merge_refuses_corrupt_reused_document(tmp_path):
    from core.semantic import publication
    publish(tmp_path)
    publish_parsed(tmp_path)
    merged = merge_integrations(tmp_path)
    folder = generation(tmp_path, 'effective')
    path = folder / 'docs' / (fingerprint('docs/card.json')+'.json')
    # The receipt is trusted; a corrupted output cannot be reused or hidden
    # by an unchanged history fast path.
    path.write_text('invalid')
    with pytest.raises(ValueError, match='Corrupt completed'):
        merge_integrations(tmp_path)
    assert publication.manifest(tmp_path, 'effective') == merged
