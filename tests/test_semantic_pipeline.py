import csv
import json
from pathlib import Path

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


def publish(root, resolved=False, located=True):
    layout = {'page_no':1,'width':100,'height':200,'rotation_ccw':0,
              'words':[{'word_index':10,'text':'12','x0':2,'y0':20,'x1':10,'y1':25},
                       {'word_index':20,'text':'E07:30','x0':20,'y0':20,'x1':40,'y1':25},
                       {'word_index':30,'text':'U14:00','x0':50,'y0':20,'x1':70,'y1':25}],
              'lines':[{'line_id':'l1','word_indices':[10,20,30],'text':'12 E07:30 U14:00',
                        'x0':2,'y0':20,'x1':70,'y1':25}]}
    source = {'source_file_id':'card','source_doc_json':'docs/card.json','source_file_name':'card.pdf','source_employee':'Test'}
    doc = root/'documents/docs/card.json'
    doc.parent.mkdir(parents=True,exist_ok=True)
    doc.write_text(json.dumps({'layout':{'pages':[layout]},'extraction':{'source_sha256':'test-digest'}}))
    def event(kind,time,word):
        return {**source,'event_id':f'{REF}:{word}','event_ts':DAY+' '+time+':00','event_kind':kind,
                'event_time_hhmm':time,'source_page_no':1,'source_line_id':'l1',
                'source_event_ref':f'docs/card.json#p1:line=l1:w{word}','parser_id':'explicit_punches'}
    events = [event('E','07:30',1)] + ([event('U','14:00',2)] if resolved else [])
    evidence = {'rows':[{'line_id':'l1','text':layout['lines'][0]['text'],'status':'matched'}],
                'row_dates':[{'line_id':'l1','date':DAY,'day':12}],
                'row_date_evidence':[{'line_id':'l1','date':DAY,'word_indices':[10]}],
                'punches':[{'line_id':'l1','word_index':2,'page_word_index':30,'time':'14:00','direction':'U',
                            'status':'matched' if resolved else 'unresolved','reason':'unmatched'}],
                'uncertain':[],'validation':{'issues':[]}}
    if located:
        evidence['layout_revision'] = fingerprint(layout)
    page = {**source,'page_ref':REF,'page_no':1,'page_year':2020,'page_month':11,
            'quality_state':'COMPLETE' if resolved else 'PARTIAL','events_extracted':len(events),
            'quality_reasons':'unmatched_punch_candidates' if not resolved else '', '_evidence':evidence}
    with EventOutputWriter(root/'events','events.csv','pages.csv',versioned=True) as writer:
        writer.append(events,[page]); writer.set_manifest({'run_id':'r','parser_version':'1','code_fingerprint':'code'})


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
    assert (generation(root,'parsed')/'events.csv').read_bytes()==(root/'events/events.csv').read_bytes()
    merge_integrations(root)
    assert (generation(root,'effective')/'events.csv').read_bytes()==(root/'events/events.csv').read_bytes()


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


def test_workspace_ingest_scope(tmp_path):
    from core.integration.workspace import submit_workspace
    from core.integration.review import SCHEMA
    run = tmp_path / "run"
    root = run / "LOT" / "artifacts"
    publish(root)
    publish_parsed(root)
    view, = snapshot(root)["pages"]
    target = next(k for k, v in view["targets"].items() if v["kind"] == "event")
    review = run / "reviews"
    path = review / "LOT" / "integration.csv"
    path.parent.mkdir(parents=True)
    with path.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, FIELDS)
        writer.writeheader()
        row = dict(page_ref=REF, revision=view["revision"], target=target, date=DAY, time="14:00", direction="U")
        writer.writerow(row)
        writer.writerow({**row, "revision": "outside-scope"})
    relative = "LOT/integration.csv"
    (review / "manifest.json").write_text(json.dumps(dict(schema=SCHEMA, run=str(run),
        lots=[dict(lot="LOT", artifacts=str(root), csv=relative)],
        pages=[dict(lot="LOT", page_ref=REF, revision=view["revision"], csv=relative,
                    pdf="LOT/pages/p.pdf", context="LOT/context/p.json")])))
    result = submit_workspace(review, ingest=False)
    assert result["counts"] == {"ACCEPTED": 1, "PAGE_NOT_AUTHORIZED": 1}
    assert not (root / "integration/history.json").exists()
    result = submit_workspace(review, ingest=True, strict=True)
    assert result["blocked"] and result["persisted"] == 0
    result = submit_workspace(review, lot="LOT", ingest=True)
    assert result["persisted"] == 1 and result["rejected"] == 1
    assert submit_workspace(review, ingest=True)["persisted"] == 0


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


@pytest.mark.parametrize("with_integration", [False, True])
def test_legacy_and_semantic_deliveries_agree_on_synthetic_lot(tmp_path, monkeypatch, with_integration):
    from concurrent.futures import ThreadPoolExecutor
    from core.config import load_pipeline_config
    from core.drive.io_json import write_json
    from core.pipeline.steps import run_filter_midnight_step
    from core.semantic.downstream import filter_effective
    from core.tools.consegna.service import build
    from core.tools.recupero_lacune import counts
    from core.tools.recupero_lacune.inventory import read_rows

    monkeypatch.setattr(counts, "ProcessPoolExecutor", ThreadPoolExecutor)
    lot = tmp_path / "Synthetic"
    lot.mkdir()
    root = lot / "artifacts"
    config_path = lot / "pipeline.json"
    write_json(str(config_path), {"pipeline": {"base_output_dir": "artifacts"},
                                  "drive": {"root_id": "synthetic"}})
    write_json(str(tmp_path / "indice.json"), {"runs": [{"config": "Synthetic/pipeline.json",
                                                            "criterio": "M P N"}]})
    publish(root, resolved=not with_integration)
    meta = {"file_id": "card", "employee": "Test", "employee_id": "synthetic-employee",
            "file_name": "card.pdf", "drive_path": "Test/card.pdf"}
    write_json(str(root / "scan/included.index.json"), {"root_id": "synthetic", "files": {"card": meta}})
    write_json(str(root / "documents/included_documents.index.json"),
               {"files": {"card": {**meta, "outputs": {"doc_json": "docs/card.json"}}}})
    write_json(str(root / "documents/excluded_documents.index.json"), {"files": {}})
    config = load_pipeline_config(config_path)
    run_filter_midnight_step(config, False)
    publish_parsed(root)
    if with_integration:
        view, = snapshot(root)["pages"]
        target = next(k for k, v in view["targets"].items() if v["kind"] == "event")
        proposal = tmp_path / "proposal.csv"
        with proposal.open("w", newline="") as stream:
            writer = csv.DictWriter(stream, FIELDS)
            writer.writeheader()
            writer.writerow(dict(page_ref=REF, revision=view["revision"], target=target,
                                 date=DAY, time="14:00", direction="U"))
        assert submit(root, proposal, ingest=True)["persisted"] == 1
    merge_integrations(root)
    filter_effective(root)
    original = (root / "events/events.csv").read_bytes()
    legacy, semantic = tmp_path / "Consegna-v1", tmp_path / "Consegna-v2"
    build(tmp_path, legacy, 1)
    build(tmp_path, semantic, 1, semantic=True)
    for name in ("conteggi.csv", "copertura_file.csv", "copertura_cartelle.csv", "lacune_file.csv"):
        assert list(read_rows(legacy / "Synthetic" / name)) == list(read_rows(semantic / "Synthetic" / name)), name
    delivered = list(read_rows(semantic / "Synthetic/conteggi.csv"))
    assert sum(int(row["totale"]) for row in delivered) == 1
    assert (root / "events/events.csv").read_bytes() == original


def test_semantic_supervision_uses_current_generation_and_never_moves_canonical_files(tmp_path):
    from core.config import PipelineConfig
    from core.semantic.downstream import filter_effective
    from core.semantic.supervision import semantic_stage_status, semantic_paths, semantic_replacement

    config = PipelineConfig(tmp_path / "pipeline.json", Path(__file__).resolve().parents[1],
                            "Synthetic", tmp_path, "synthetic")
    publish(tmp_path, resolved=True)
    publish_parsed(tmp_path)
    assert semantic_stage_status(config, "merge_integrations")["run"]
    merge_integrations(tmp_path)
    assert not semantic_stage_status(config, "merge_integrations")["run"]
    assert semantic_stage_status(config, "filter_midnight")["run"]
    filter_effective(tmp_path)
    assert not semantic_stage_status(config, "filter_midnight")["run"]
    paths = semantic_paths(config)
    assert paths.cleaned_events_csv.parent.parent.name == "generations"
    assert paths.shifts_dir.parent.name == paths.cleaned_events_csv.parent.name
    legacy = config.paths.pairing_report
    legacy.parent.mkdir(parents=True, exist_ok=True)
    legacy.write_text("legacy", encoding="utf-8")
    paths.pairing_report.parent.mkdir(parents=True, exist_ok=True)
    paths.pairing_report.write_text("semantic", encoding="utf-8")
    canonical = paths.cleaned_events_csv.read_bytes()
    with pytest.raises(RuntimeError, match="rollback"):
        with semantic_replacement(config, "pair_events"):
            assert not paths.pairing_report.exists()
            paths.pairing_report.write_text("incomplete", encoding="utf-8")
            raise RuntimeError("rollback")
    assert paths.pairing_report.read_text() == "semantic"
    assert legacy.read_text() == "legacy"
    assert paths.cleaned_events_csv.read_bytes() == canonical
    with semantic_replacement(config, "filter_midnight"):
        assert paths.cleaned_events_csv.read_bytes() == canonical
