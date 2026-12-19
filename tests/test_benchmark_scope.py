"""Physical page scope and frozen-context regressions, without real OCR or Drive."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from core.documents import task_workers
from core.documents.ocr_options import OcrOptions
from core.documents.workers import extract_and_write
from core.drive.io_json import load_json
from core.pipeline.fingerprints import file_digest
from core.tools import benchmark_extraction
from core.tools.benchmark_scope import selected_ranges
from test_document_tasks import make_pdf


def test_nonconsecutive_sample_only_extracts_selected_pages_and_full_document_mode(tmp_path, monkeypatch):
    dataset=tmp_path/'dataset'; dataset.mkdir()
    pdf=dataset/'sample.pdf'; pdf.write_bytes(make_pdf(20,rows=2))
    row=extract_and_write(pdf.read_bytes(),{'file_id':'synthetic','employee':'Test'},str(dataset),.72,.08,OcrOptions(enabled=True))
    frozen=dataset/row['doc_json']
    doc=dict(id='sample',layout=row['doc_json'],layout_sha256=file_digest(frozen),
             pdf='sample.pdf',source_sha256=file_digest(pdf),pages=[{'page_no':2},{'page_no':19}])
    baseline=load_json(str(frozen)); captured=[]
    original=task_workers.extract_page_record
    def observe(page,**kwargs):
        captured.append(page.page_number)
        return original(page,**kwargs)
    monkeypatch.setattr(task_workers,'extract_page_record',observe)
    monkeypatch.setattr(benchmark_extraction,'ProcessPoolExecutor',ThreadPoolExecutor)
    options=OcrOptions(enabled=True)
    first=tmp_path/'selected'; first.mkdir()
    details=benchmark_extraction.extract_frozen_documents(dataset,first,[doc],options,workers=2,batch_size=4,threshold=1)['sample']
    assert sorted(captured)==[2,19]
    assert details['pages_executed']==2 and details['context_pages']==18 and details['page_errors']==0
    payload=load_json(details['path'])
    assert payload['document']['page_count']==20
    assert [p['page_no'] for p in payload['layout']['pages']]==list(range(1,21))
    assert all(p==baseline['layout']['pages'][p['page_no']-1] for p in payload['layout']['pages'] if p['page_no'] not in {2,19})
    assert payload['extraction']['benchmark_scope']['extracted_pages']==[2,19]
    assert file_digest(frozen)==doc['layout_sha256']
    captured.clear()
    second=tmp_path/'full'; second.mkdir()
    details=benchmark_extraction.extract_frozen_documents(dataset,second,[doc],options,workers=2,batch_size=4,threshold=1,unit='documents')['sample']
    assert sorted(captured)==list(range(1,21))
    assert details['pages_executed']==20 and details['context_pages']==0


def test_selected_ranges_never_bridge_gaps():
    doc={'pages':[{'page_no':n} for n in (1,2,3,7,10,11)]}
    assert selected_ranges(doc,20,unit='pages',batch_size=2,threshold=1)==([1,2,3,7,10,11],[(1,2),(3,3),(7,7),(10,11)])
