"""Short day/month rows with parenthesized weekday and explicit clocks."""
from copy import deepcopy

import pytest
from core.events.extraction.parsers.explicit_punches import ExplicitPunchesEngine
from core.events.extraction.page_evidence import analyze_page
from core.semantic.parser_compatibility import SELECTORS, valid_hold
from core.workspace.parsed import _check_hold_result
from tests.test_structural_engines import document
from tests.test_punch_column_geometry import _parse, _semantic_page


TITLE = [(10, "CARTELLINO DEL MESE DI GIUGNO 2024")]
HEADER = [(10, "Data"), (60, "Giustificativi"), (140, "Timbrature")]
ROWS = [
    [(10,"10/06"),(35,"(lu)"),(140,"E07.21(84)"),(190,"U14.47(84)")],
    [(10,"11/06"),(35,"(ma)"),(60,"0012(1)")],
    [(10,"12/06"),(35,"(8i)"),(140,"E13,24/003(84),"),(210,"U20:28")],
    [(10,"13/06"),(35,"(gi)"),(140,"UJ02.49/003(84)"),(210,"E12.58(84)"),(260,"U20.18(84)")],
    [(10,"14/06"),(35,"(ve)"),(140,"E"),(155,"07.10(84)"),(210,"U14.25"),(270,"06:15")],
]


def fixture(rows=ROWS, title=TITLE, header=HEADER):
    return document([title,header,*rows])


def punches(doc):
    return [(row.printed_date.isoformat(),e.event_kind,e.event_time_hhmm)
            for row in ExplicitPunchesEngine().parse_document(doc) for e in row.events]


def test_exact_short_date_clock_and_damaged_weekday_with_neighbours():
    d=fixture();frozen=deepcopy(d)
    expected=[("2024-06-10","E","07:21"),("2024-06-10","U","14:47"),
              ("2024-06-12","E","13:24"),("2024-06-12","U","20:28"),
              ("2024-06-13","E","12:58"),("2024-06-13","U","20:18"),
              ("2024-06-14","E","07:10"),("2024-06-14","U","14:25")]
    assert punches(d)==expected
    events,page=_parse(d)
    assert len(events)==8
    semantic,_=_semantic_page(d,events,page)
    evidence=analyze_page(d['layout']['pages'][0],d['document']['full_text'])
    assert len(evidence['punches'])==8
    assert any(g['text']=='UJ02.49/003(84)' and g['reason']=='unrecognized_punch_lexeme' and g['bbox'] for g in evidence['uncertain'])
    assert any(g['reason']=='unrecognized_punch_lexeme' for g in semantic['gaps'])
    assert d==frozen


@pytest.mark.parametrize('title,header,rows',[
    ([(10,'Cartellino del mese di Giugno')],HEADER,ROWS),
    (TITLE,[(10,'Data'),(140,'Totali')],ROWS),
    (TITLE,HEADER,ROWS[:2]),
    ([(10,'Cartellino del mese di Luglio 2024')],HEADER,ROWS),
])
def test_no_calendar_or_insufficient_structural_witnesses_is_held(title,header,rows):
    d=fixture(rows,title,header)
    assert not punches(d)
    evidence=analyze_page(d['layout']['pages'][0],d['document']['full_text'])
    assert not evidence['punches']
    assert evidence['uncertain']


def test_conflicting_weekday_and_ambiguous_malformed_tokens_are_not_guessed():
    rows=deepcopy(ROWS)
    rows[2][1]=(35,"(sa)")
    rows[3].extend([(310,"E29.12(84)"),(350,"U19.70(84)"),(390,"E19.12xyz")])
    d=fixture(rows)
    events=punches(d)
    assert all(v[0]!="2024-06-12" for v in events)
    assert all(v[2] not in {"29:12","19:70","19:12","02:49"} for v in events)
    assert len(events)==6


def test_selector_includes_short_rows_even_without_period_and_compounds_old_patches():
    d=fixture(title=[(10,"Cartellino senza anno")]);layout=d['layout']['pages'][0]
    assert SELECTORS['short_date_cartellino.v1'](layout)
    assert SELECTORS['d11_lecco_continuation_short_date.v1'](layout)
    simple = document([[(10,"17 Lu"),(140,"E08:00")]])['layout']['pages'][0]
    assert not SELECTORS['short_date_cartellino.v1'](simple)


def test_exact_ready_additions_guard_refuses_other_ids_dates_and_mutated_source():
    ref="fixture#p1";ident="event:"+"a"*64
    proof=dict(source_digest="b"*64,layout_revision="c"*64,
               events={ident:dict(new_ts="2024-06-10 07:21:00",time="07:21",direction="E",anchor_digest="d"*64)})
    hold=dict(workspace_revision=1,generation="x",pages={},expected_ready_added=1,additions={ref:proof})
    assert valid_hold(hold)
    old={};new={(ref,ident):("2024-06-10 07:21:00","E","07:21")}; sources={('s','payload')}
    _check_hold_result((old,sources),(new,sources),hold)
    for result in (({(ref,"event:"+"b"*64):next(iter(new.values()))},sources),
                   ({(ref,ident):("2024-06-11 07:21:00","E","07:21")},sources),
                   (new,{('s','changed')})):
        with pytest.raises(ValueError):
            _check_hold_result((old,sources),result,hold)


def _short_date_pdf(*args,**kwargs):
    from io import BytesIO
    from reportlab.pdfgen.canvas import Canvas
    stream=BytesIO();canvas=Canvas(stream)
    # Wider spacing than the synthetic coordinate fixture to keep PDF
    # native words separate and source anchors stable.
    for i, row in enumerate([TITLE,HEADER,ROWS[0],ROWS[1],ROWS[2],ROWS[3]]):
        for x,t in row:
            canvas.setFont('Courier',8)
            canvas.drawString(x if x<=35 else x*1.6,790-i*12,t)
    canvas.showPage();canvas.drawString(10,810,'RIEPILOGO CONTATORI TEORICO ASSENZE')
    for i in range(8):
        canvas.drawString(10,790-i*20,'Riepilogo saldo permessi ferie straordinari maturato goduto residuo')
    canvas.save();return stream.getvalue()


@pytest.mark.parametrize('bad_proof',[False,True])
def test_protected_additions_actual_cli(tmp_path,monkeypatch,bad_proof):
    from pathlib import Path
    from core.drive.io_json import write_json
    from core.drive.scan.inventory import location
    from core.events.extraction import versioning
    from core.events.extraction.parsers import structural_rows
    from core.events.extraction.source_context import normalize_source_doc_json
    from core.pipeline.fingerprints import fingerprint
    from core.semantic import direct_parse
    from core.semantic.input_coverage import verify_inputs
    from core.semantic.parse_checkpoints import ordered_inputs
    from core.semantic.parser_compatibility import CompatibilityPreviousDocument
    from core.semantic.publication import read_documents
    from core.semantic.models import event_pairing_status
    from core.workspace.parsed import active,_protected_identity_snapshot
    from core.workspace.store import Workspace
    from tests import test_s3_parsed

    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1]/'src/scripts'))
    import parse_documents
    monkeypatch.setattr(test_s3_parsed,'make_pdf',_short_date_pdf)
    cfg=test_s3_parsed.prepare(tmp_path,monkeypatch);root=cfg.paths.pipeline_root;block=root.parent.parent
    write_json(str(block/'manifest.json'),{'type':'block','name':'block'})
    write_json(str(root.parent/'manifest.json'),{'type':'lot','name':'lot','drive_root_id':'root'})
    settings=block/'config.json';write_json(str(settings),{'steps':{}});cli=['--run',str(block),'--lot','lot']
    actual=versioning.current_parser();prior=dict(actual,parser_version='1.1.8',code_fingerprint='a'*64)
    with monkeypatch.context() as baseline:
        baseline.setattr(structural_rows,'short_date_rows',lambda _: {})
        baseline.setattr(versioning,'current_parser',lambda:prior)
        assert parse_documents.main(cli)==0
    before=list(read_documents(root,'parsed'));path,lot=location(root);ws=Workspace(path)
    with ws.transaction() as db:
        manifest=active(db,lot);revision=ws._revision(db);sealed=_protected_identity_snapshot(db,lot)
        inputs=ordered_inputs(db,lot,verify_inputs(root,check_files=False))
    assert len(sealed[0])==0
    run=dict(versioning.new_run(versioning.parser_config(5)),status='complete');additions={}
    for _,(ordinal,row) in inputs.items():
        key=normalize_source_doc_json(doc_json=row['doc_json'],input_dir=str(root/'documents'))
        old=next(d for d in before if d['document_id']==key);page=old['pages'][0];ref=page['page_ref']
        plan=dict(reuse=[old['pages'][1]['page_ref']],hold=[],hold_page_proofs={},input_fingerprint=manifest['parser']['document_fingerprints'][key]);
        with monkeypatch.context() as shadow:
            shadow.setattr(direct_parse,'parser_work',lambda _:tmp_path/'shadow')
            fresh,_=direct_parse.parse_one(root,row,run,ordinal,CompatibilityPreviousDocument(old,plan,retain_event_evidence=True),manifest['generation'])
        new=fresh['pages'][0];proofs={e['id']:dict(new_ts=e['value']['event_ts'],time=e['value']['event_time_hhmm'],direction=e['value']['event_kind'],anchor_digest=fingerprint(e['anchor'])) for e in new['entities'] if e['type']=='event' and event_pairing_status(e)=='READY'}
        assert len(proofs)==6  # 10, 12, 13; damaged weekday bracketed by 11/13
        additions[ref]=dict(source_digest=page['integration_context']['page']['source_digest'],layout_revision=page['diagnostics']['layout_revision'],events=proofs)
    # Deliberately test the actual CLI transaction, not just a map comparison.
    config=versioning.parser_config(5);patch=dict(schema='nursind.parser_patch.v1',id='short-date-test',selector='short_date_cartellino.v1',scope='page',**{'from':fingerprint([prior,config]),'to':fingerprint([actual,config])})
    hold=dict(workspace_revision=revision,generation=manifest['generation'],pages={},expected_ready_added=sum(len(p['events']) for p in additions.values()),additions=additions)
    patch['hold']=hold
    if bad_proof:
        next(iter(next(iter(additions.values()))['events'].values()))['anchor_digest']='f'*64
    write_json(str(settings),{'steps':{'extract_events':{'parser_patches':[patch]}}});result=parse_documents.main(cli)
    with ws.transaction() as db:
        final=active(db,lot);snapshot=_protected_identity_snapshot(db,lot)
        if bad_proof:
            assert result!=0
            assert final['generation']==manifest['generation'] and ws._revision(db)==revision
            assert snapshot==sealed
            return
        assert result==0
        assert len(snapshot[0])==hold['expected_ready_added'] and snapshot[1]==sealed[1]
        for ref,proof in additions.items():
            for ident,e in proof['events'].items():
                assert snapshot[0][(ref,ident)]==(e['new_ts'],e['direction'],e['time'])
    after=list(read_documents(root,'parsed'));assert all(a['pages'][1]==b['pages'][1] for a,b in zip(before,after))
    assert parse_documents.main(cli)==0
