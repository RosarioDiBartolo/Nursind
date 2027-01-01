from copy import deepcopy

import pytest
from core.semantic.page_state import functional_state, refresh_state, issue_gap
from core.semantic.manual_gap_review import apply_page, reviewed_gaps
from core.semantic.ocr_gaps import ocr_issues
from core.documents.ocr_options import OcrOptions
from core.documents.rapid_ocr import layout_from_readings
from core.integration.service import snapshot
from core.explorer.index_projection import project_page
from core.semantic.publication import read_documents
from core.semantic.merge import merge_integrations
from test_semantic_pipeline import publish, publish_parsed


def page(documentary='EMPTY_VALID'):
    return dict(page_ref='doc#p1', quality={'parser':documentary}, page_record={},
                integration_context={'revision':'r'}, gaps=[], entities=[])


def test_five_states_and_graphical_independence():
    p = page()
    assert functional_state(refresh_state(p)) == 'READY'
    p['gaps'].append(issue_gap(p,'unanchored','missing_anchor'))
    assert functional_state(refresh_state(p)) == 'READY'
    p['gaps'].append(issue_gap(p,'ocr_quality','low_confidence_date_or_clock'))
    assert functional_state(refresh_state(p)) == 'REVIEW_REQUIRED'
    assert functional_state(apply_page(p,reviewed_gaps(p))) == 'CLOSED_WITH_LIMITATIONS'
    assert functional_state(refresh_state(page('NON_ATTENDANCE'))) == 'EXCLUDED'
    assert functional_state(refresh_state(page('PARSER_ERROR'))) == 'BLOCKED'


def test_closed_documentary_label_does_not_hide_new_evidence():
    for legacy in ('COMPLETE','EMPTY_VALID','NON_ATTENDANCE'):
        p = page(legacy)
        p['gaps'].append(issue_gap(p,'ocr_quality','malformed_clock'))
        assert refresh_state(p)['page_record']['quality_state'] == 'REVIEW_REQUIRED'
        assert p['quality']['documentary_state'] == legacy


def test_review_and_explorer_share_current_generation(tmp_path):
    publish(tmp_path, resolved=False)
    publish_parsed(tmp_path)
    merge_integrations(tmp_path)
    pages = [p for d in read_documents(tmp_path,'effective') for p in d['pages']]
    expected = {p['page_ref'] for p in pages if project_page(p,'doc',1,'effective',[])['row']['state']=='REVIEW_REQUIRED'}
    actual = {v['page']['page_ref'] for v in snapshot(tmp_path)['pages']}
    assert actual == expected and actual


def test_rapidocr_spatial_contract_and_token_quality():
    assert OcrOptions().engine == 'rapidocr'
    layout = layout_from_readings([('E07:58', [[100,200],[180,200],[180,230],[100,230]], .48)],
                                   page_no=2,width=300,height=400,image_size=(1200,1600))
    word, = layout['words']
    assert (word['x0'],word['y0'],word['line_id'],word['confidence']) == (25,50,'p2_l1',48)
    assert next(ocr_issues(layout,{}))['reason'] == 'low_confidence_date_or_clock'
    assert list(ocr_issues(layout_from_readings([('07:58', [[100,200],[180,200],[180,230],[100,230]], .48)],
        page_no=2,width=300,height=400,image_size=(1200,1600)),{})) == []


def test_ocr_gap_uses_punch_fragments_without_including_an_adjacent_duration():
    layout = {'words': [
        {'word_index': 1, 'line_id': 'row', 'text': '07:', 'confidence': 48},
        {'word_index': 2, 'line_id': 'row', 'text': '58', 'confidence': 90},
        {'word_index': 3, 'line_id': 'row', 'text': '08:00', 'confidence': 40},
    ]}
    evidence = {'punches': [{'line_id': 'row', 'word_indices': [1, 2], 'status': 'matched'}]}
    issue, = ocr_issues(layout, evidence)
    assert issue['word_indices'] == [1]
    assert issue['confidence'] == 48
    assert list(ocr_issues(layout, evidence, confidence_threshold=45)) == []


def test_period_target_requires_an_unresolved_date():
    from core.integration.catalog import page_catalog

    evidence = {'punches': [], 'uncertain': [], 'row_dates': [], 'rows': []}
    page = {'page_year': None, 'page_month': None, 'quality_state': 'NON_ATTENDANCE',
            'source_file_id': '', 'source_doc_json': 'fixture.json'}
    assert page_catalog(page, evidence, [], [])['targets'] == {}

    page['quality_state'] = 'UNRECOGNIZED'
    evidence['rows'] = [{'line_id': 'row', 'status': 'unresolved'}]
    targets = page_catalog(page, evidence, [], [])['targets']
    assert {target['kind'] for target in targets.values()} == {'period', 'date', 'event'}


def test_native_monthly_balance_continuation_keeps_daily_and_ocr_cases_in_review():
    from core.events.extraction.page_evidence import analyze_page

    text = "\n".join([
        "Stampa del 04/01/2025",
        "Rilevazione del mese di DICEMBRE 2024",
        "HPRX4 (ORE 4 ANNO PREC. 06.43 00.00 06.43",
        "PERPE (PERMESSI PERSONALI 18.00 00.00 18.00",
    ])
    native = {"method": "normal", "has_text_layer": True}
    balance = analyze_page({}, text, extraction_meta=native)
    assert balance["relevance"] == "non_attendance"
    assert balance["classification_evidence"]["non_attendance_family"] == "monthly_accounting_continuation"
    daily = analyze_page({}, text + "\nlu 02 E0758 U1400", extraction_meta=native)
    assert daily["relevance"] != "non_attendance"
    ocr = analyze_page({}, text, extraction_meta={"method": "ocr", "has_text_layer": True})
    assert ocr["relevance"] == "unknown"


def test_ocr_upgrade_preserves_valid_pages_until_explicit_refresh(tmp_path, monkeypatch, caplog):
    from core.documents import ocr as engine
    from core.documents.task_workers import extract_range, read_page_checkpoint
    from tests.test_document_ocr import make_pdf, TSV
    source = tmp_path/'mixed.pdf'
    source.write_bytes(make_pdf('native','scan','blank'))
    monkeypatch.setattr(engine,'check_tesseract',lambda _: 'tesseract')
    monkeypatch.setattr(engine,'_run_tesseract',lambda *_: TSV)
    old = tmp_path/'old'
    extract_range(str(source),1,3,str(old),OcrOptions(enabled=True,engine='tesseract'),.72,.08)
    from core.documents import rapid_ocr
    def new_model(raster, options, *, page_no,width,height,origin):
        return rapid_ocr.layout_from_readings([('E09:12',[[100,200],[180,200],[180,230],[100,230]],.97)],
            page_no=page_no,width=width,height=height,image_size=raster.size,origin=origin)
    monkeypatch.setattr(rapid_ocr,'recognize',new_model)
    resumed = tmp_path/'resumed'
    with caplog.at_level('INFO'):
        info = extract_range(str(source),1,3,str(resumed),OcrOptions(enabled=True),.72,.08,str(old))
    assert 'unconfirmed for PP-OCRv6-medium=1' in caplog.text
    assert (info['pages_reused'],info['pages_executed']) == (3,0)
    assert info['ocr_pages_reused'] == 1
    assert read_page_checkpoint(resumed/'page-2.json')['layout'] == read_page_checkpoint(old/'page-2.json')['layout']
    new = tmp_path/'new'
    info = extract_range(str(source),1,3,str(new),OcrOptions(enabled=True),.72,.08,str(resumed),
                         refresh_pages=(2,))
    assert (info['pages_reused'],info['pages_executed']) == (2,1)
    assert read_page_checkpoint(new/'page-2.json')['metadata']['ocr_engine'] == 'PP-OCRv6-medium'
    assert read_page_checkpoint(new/'page-1.json')['metadata']['method']=='normal'
    assert read_page_checkpoint(new/'page-3.json')['metadata']['method']=='blank'


def test_rapidocr_fallback_is_explicit(monkeypatch):
    from core.documents import ocr
    from types import SimpleNamespace
    calls=[]
    def run(page, opts):
        calls.append(opts.engine)
        if opts.engine=='rapidocr':
            raise ocr.OcrError('timeout')
        return {'ocr_engine':'tesseract'}
    monkeypatch.setattr(ocr,'_recognize_page',run)
    result = ocr.recognize_page(SimpleNamespace(page_number=1),OcrOptions(enabled=True,fallback=True))
    assert result['ocr_fallback'] and result['ocr_engine']=='tesseract'
    assert calls==['rapidocr','tesseract']
    with pytest.raises(ocr.OcrError):
        ocr.recognize_page(SimpleNamespace(page_number=1),OcrOptions(enabled=True))


def test_historical_ai_rebinds_only_to_same_pdf(tmp_path):
    from core.integration.ai_review_materialization import merge_ai_documents
    from test_ai_review_apply import setup, event
    payload = setup(tmp_path,[event()],resolved=True)
    original = list(read_documents(tmp_path,'parsed'))
    changed = deepcopy(payload)
    changed['pages'][0]['revision']='old-accepted-revision'
    docs, report = merge_ai_documents(original,changed)
    assert report['counts']=={'confirmed':1}
    assert len([e for e in docs[0]['pages'][0]['entities'] if e['type']=='event'])==2
    changed['pages'][0]['source_digest']='wrong-pdf'
    docs, report = merge_ai_documents(original,changed)
    assert report['counts']=={'global_conflict':1}
    assert functional_state(docs[0]['pages'][0])=='REVIEW_REQUIRED'


def test_rapidocr_overlapping_clock_fragments_keep_original_geometry():
    items = [('07:',[[10,20],[60,20],[60,40],[10,40]],.99),
             (':58',[[58,20],[90,20],[90,40],[58,40]],.96),
             (':30',[[100,20],[130,20],[130,40],[100,40]],.99)]
    words = layout_from_readings(items,page_no=1,width=200,height=100,image_size=(200,100))['words']
    assert [(w['text'],w['x0'],w['x1']) for w in words] == [('07:58',10,90),(':30',100,130)]
    assert words[0]['confidence'] == 96


def test_review_generation_excludes_recovered_page_in_both_modes(tmp_path):
    from core.integration.distributed import generate
    from core.integration.review_package import prepare_package
    from core.integration.ai_review_apply import apply_lot
    from test_distributed_review import setup_lot
    from test_ai_review_apply import event
    from test_observations_v2 import context
    root, _ = setup_lot(tmp_path,'LOT')
    assert generate(tmp_path,lot='LOT',observations=True)['pages'] == 1
    apply_lot(root,dict(schema='nursind.observations.v2',source={'type':'ai','model':'test'},
                       pages=[dict(**context(root),status='ok',observations=[event('14:00','U')])]))
    assert not snapshot(root)['pages']
    assert generate(tmp_path,lot='LOT',observations=True)['pages'] == 0
    assert generate(tmp_path,lot='LOT')['pages'] == 0
    with pytest.raises(ValueError,match='Nessuna pagina selezionata'):
        prepare_package(tmp_path,tmp_path/'new.zip',lot='LOT')


def test_existing_direct_ai_cannot_silently_drop_observation(tmp_path):
    from core.integration.ai_review_apply import apply_lot
    from test_ai_review_apply import setup,event
    payload = setup(tmp_path,[event(),event('18:00','U')])
    first, _ = apply_lot(tmp_path,payload)
    smaller = deepcopy(payload)
    smaller['pages'][0]['observations'].pop()
    with pytest.raises(ValueError,match='perderebbe osservazioni'):
        apply_lot(tmp_path,smaller)
    assert merge_integrations(tmp_path) == first


def test_ocr_low_confidence_day_and_unmatched_daily_row_are_concrete_gaps():
    layout = layout_from_readings([('12',[[10,20],[30,20],[30,40],[10,40]],.51)],
                                  page_no=1,width=100,height=100,image_size=(100,100))
    evidence = {'row_date_evidence':[{'word_indices':[0]}],
                'rows':[{'line_id':'p1_l1','status':'unresolved','text':'12'}]}
    assert {g['reason'] for g in ocr_issues(layout,evidence)} == {
        'low_confidence_date_or_clock','ocr_unmatched_daily_row'}


def test_old_ai_observation_exact_semantics_does_not_block_for_layout_change():
    from test_gap_v4 import punch
    p = page('COMPLETE')
    p['entities'] = [punch('e',12,'08:00','E')]
    p['observations'] = [dict(observation_id='accepted',type='event',source_status='VERIFIED',
                              reconciliation={'state':'STALE'},date='2020-11-12',time='08:00',direction='E')]
    assert functional_state(refresh_state(p)) == 'READY'
    p['observations'][0]['time'] = '09:00'
    assert functional_state(refresh_state(p)) == 'REVIEW_REQUIRED'
    p['observations'][0]['time'] = '08:00'
    assert functional_state(refresh_state(p)) == 'READY'


def test_rapidocr_pipe_timeout_is_bounded():
    from threading import Event
    from time import monotonic
    from core.documents.ocr import OcrError
    from core.documents.rapid_ocr import send_request
    release = Event()
    class StalledPipe:
        def send_bytes(self, data):
            release.wait(5)
    start = monotonic()
    try:
        with pytest.raises(OcrError, match='rapidocr_timeout'):
            send_request(StalledPipe(), b'data', started=start, timeout=.1, page_no=1)
        assert monotonic()-start < 2
    finally:
        release.set()


def test_incomplete_ai_receipt_is_not_evidence_of_absence():
    p = page('EMPTY_VALID')
    p['agent_reviews'] = [dict(observation_id='truncated',source={'type':'ai','model':'m'},agent_status='truncated')]
    assert functional_state(refresh_state(p)) == 'REVIEW_REQUIRED'
    p['agent_reviews'].append(dict(observation_id='ok',source={'type':'ai','model':'m'},agent_status='ok'))
    assert functional_state(refresh_state(p)) == 'READY'


def test_conflicting_gaps_count_as_residual_and_explorer_labels_ocr():
    from core.semantic.gap_summary import summarize
    from core.semantic.gap_diagnostics import classify_gaps
    from core.explorer.priorities import annotate
    p=page('EMPTY_VALID')
    p['integration_context']['targets']={}
    p['gaps']=[issue_gap(p,'ocr_quality','malformed_clock'),
               issue_gap(p,'historical_conflict','incompatible_integration',status='CONFLICTING')]
    refresh_state(p)
    assert functional_state(p)=='REVIEW_REQUIRED'
    summary=summarize([{'document_id':'doc','pages':[p]}])
    assert summary['residual']['gaps']==2 and summary['page_states']=={'REVIEW_REQUIRED':1}
    items=[dict(id=g['gap_id'],kind='semantic_gap',detail=g) for g in p['gaps']]
    annotate(items,{},classify_gaps(p))
    assert [i['priority'] for i in items]==['high','high']
