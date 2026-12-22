import pytest
from core.semantic import parse_checkpoints as rt
from pathlib import Path
from io import BytesIO
from concurrent.futures import ThreadPoolExecutor
from reportlab.pdfgen.canvas import Canvas
from core.events.extraction import versioning, page_analysis
from core.pipeline.fingerprints import fingerprint
from core.semantic.publication import read_documents
from core.semantic.direct_parse import complete
from core.documents import task_runtime
from core.documents.checkpoint_runtime import run_checkpoint_extract
from core.drive.io_json import write_json
from tests.test_s2_workspace_sources import config


def test_runtime_mixed_document_patch(tmp_path, monkeypatch):
    cfg=config(tmp_path); files={}
    for key in ('a','b'):
        stream=BytesIO(); canvas=Canvas(stream)
        for page in (1,2):
            canvas.drawString(20,810,"RIEPILOGO CONTATORI TEORICO ASSENZE")
            for i in range(8):
                canvas.drawString(20,790-i*20,"Riepilogo saldo permessi ferie straordinari maturato goduto residuo")
            if key=='b' and page==2: canvas.drawString(20,600,'Annotazione 07:060')
            canvas.showPage()
        canvas.save(); src=tmp_path/(key+'.pdf'); src.write_bytes(stream.getvalue())
        files['local::'+key]=dict(file_id='local::'+key,employee='Synthetic',local=True,drive_path=str(src),file_name=key+'.pdf',type='file')
    write_json(str(cfg.paths.scan_included_index),dict(root_id='root',generated_at='2026-01-01',employee_count=1,files=files))
    monkeypatch.setattr(task_runtime,'ProcessPoolExecutor',ThreadPoolExecutor)
    assert run_checkpoint_extract(cfg)['status']=='ok'
    baseline=rt.run_parse(cfg); docs=list(read_documents(cfg.paths.pipeline_root,'parsed'))
    assert all(complete(p) for d in docs for p in d['pages'])
    actual=versioning.current_parser(); synthetic=dict(actual,code_fingerprint='c'*64)
    monkeypatch.setattr(versioning,'current_parser',lambda:synthetic)
    target=fingerprint([synthetic,baseline['parser']['config']]); old=baseline['parser']['parser_fingerprint']
    declaration={'schema':'nursind.parser_patch.v1','id':'fixture-mixed','from':old,'to':target,
                 'selector':'d8.5_card_marker_zero.v1','scope':'page'}
    cfg.step=lambda _: {'parser_patches':[declaration]}
    calls=[]; original=rt.parse_one; pages_seen=[]; choose=page_analysis.choose_page_parser
    def track(*args,**kwargs):
        calls.append(args[1]['file_id']); return original(*args,**kwargs)
    def track_page(*args,**kwargs):
        pages_seen.append(args[3]); return choose(*args,**kwargs)
    monkeypatch.setattr(rt,'parse_one',track); monkeypatch.setattr(page_analysis,'choose_page_parser',track_page)
    promote = rt.promote
    def stop_before_publish(*args, **kwargs):
        raise KeyboardInterrupt('synthetic interruption before promotion')
    monkeypatch.setattr(rt, 'promote', stop_before_publish)
    with pytest.raises(KeyboardInterrupt):
        rt.run_parse(cfg)
    assert calls == ['local::b'] and pages_seen == [2]
    monkeypatch.setattr(rt, 'promote', promote)
    after=rt.run_parse(cfg)
    assert calls==['local::b'] and pages_seen==[2], (calls,pages_seen,after['parser']['parser_compatibility'])
    new_docs=list(read_documents(cfg.paths.pipeline_root,'parsed'))
    for d in new_docs:
        file=d['pages'][0]['page_record']['source_file_id']
        expected=[old,old] if file=='local::a' else [old,target]
        assert [p['page_record']['parser_run']['parser_fingerprint'] for p in d['pages']]==expected
        if file=='local::a': assert after['document_hashes'][d['document_id']]==baseline['document_hashes'][d['document_id']]
    decisions=after['parser']['parser_compatibility']['documents']
    assert decisions['local::a']['mode']=='reuse_document' and decisions['local::b']['mode']=='partial'
    assert rt.run_parse(cfg)==after and calls==['local::b'] and pages_seen==[2]


from core.semantic import parse_checkpoints as runtime
from pathlib import Path
from core.events.extraction import versioning
from core.pipeline.fingerprints import fingerprint
from core.semantic.publication import read_documents
from core.semantic.direct_parse import complete
from tests.test_s3_parsed import prepare


def test_runtime_exact_resume(tmp_path, monkeypatch):
    import tests.test_s3_parsed as s3
    from io import BytesIO
    from reportlab.pdfgen.canvas import Canvas
    def accounting_pdf(*args, **kw):
        stream=BytesIO(); canvas=Canvas(stream)
        for _ in range(2):
            canvas.drawString(20,810,"RIEPILOGO CONTATORI TEORICO ASSENZE")
            for i in range(8):
                canvas.drawString(20,790-i*20,"Riepilogo saldo permessi ferie straordinari maturato goduto residuo")
            canvas.showPage()
        canvas.save(); return stream.getvalue()
    monkeypatch.setattr(s3,'make_pdf',accounting_pdf)
    cfg=prepare(tmp_path,monkeypatch)
    baseline=runtime.run_parse(cfg)
    docs=list(read_documents(cfg.paths.pipeline_root,'parsed'))
    assert all(complete(p) for d in docs for p in d['pages']), [(p['quality']['documentary_state']) for d in docs for p in d['pages']]
    actual=versioning.current_parser(); synthetic=dict(actual,code_fingerprint='b'*64)
    monkeypatch.setattr(versioning,'current_parser',lambda:synthetic)
    config=baseline['parser']['config']; target=fingerprint([synthetic,config]); old=baseline['parser']['parser_fingerprint']
    declaration={'schema':'nursind.parser_patch.v1','id':'fixture','from':old,'to':target,
                 'selector':'d8.5_card_marker_zero.v1','scope':'page'}
    cfg.step=lambda _: {'parser_patches':[declaration]}
    calls=[]; original=runtime.parse_one
    def track(*args,**kwargs):
        calls.append(args[1]['file_id']); return original(*args,**kwargs)
    monkeypatch.setattr(runtime,'parse_one',track)
    promote = runtime.promote
    def stop_after_publish(*args, **kwargs):
        promote(*args, **kwargs)
        raise KeyboardInterrupt('synthetic interruption after promotion')
    monkeypatch.setattr(runtime, 'promote', stop_after_publish)
    with pytest.raises(KeyboardInterrupt):
        runtime.run_parse(cfg)
    monkeypatch.setattr(runtime, 'promote', promote)
    after=runtime.run_parse(cfg)
    assert not calls, [(k,v.get("mode"),v.get("reason")) for k,v in after["parser"]["parser_compatibility"]["documents"].items()]
    assert after['document_hashes']==baseline['document_hashes']
    assert after['parser']['parser_compatibility']['patch']['id']=='fixture'
    assert after['parser']['parser_fingerprint']==target
    assert runtime.run_parse(cfg)==after
    assert all(p['page_record']['parser_run']['parser_fingerprint']==old for d in read_documents(cfg.paths.pipeline_root,'parsed') for p in d['pages'])

