"""Offline regression tests for mixed PDF extraction and OCR failure handling."""

from io import BytesIO
import json
import subprocess
from types import SimpleNamespace

from PIL import Image
import pytest
from reportlab.lib.utils import ImageReader
from reportlab.pdfgen.canvas import Canvas

from core.documents import ocr as engine
from core.documents.ocr import OcrError
from core.documents.ocr_options import OcrOptions
from core.documents.page_extraction import extract_document_pages
from core.documents.page_extraction import ocr_reason
from core.documents.workers import extract_and_write
from core.pdf import extract_layout


TSV = (
    "level\tpage_num\tblock_num\tpar_num\tline_num\tword_num\tleft\ttop\twidth\theight\tconf\ttext\n"
    "5\t1\t1\t1\t1\t1\t100\t200\t80\t30\t91.5\t01/03/2024\n"
    "5\t1\t1\t1\t1\t2\t400\t201\t70\t30\t85.5\t07:58\n"
    "5\t1\t1\t1\t1\t3\t800\t200\t70\t30\t60.0\t14:12\n"
)


def test_unmapped_font_requests_ocr_even_with_a_dense_native_layer():
    text = "(cid:0)(cid:0)(cid:7)" * 100
    assert ocr_reason(None, text, {}, OcrOptions(enabled=True, engine="tesseract"), 0.72) == "unmapped_pdf_glyphs"


def make_pdf(*kinds: str) -> bytes:
    stream = BytesIO()
    canvas = Canvas(stream, pagesize=(300, 400))
    for kind in kinds:
        if kind in {"scan", "header_scan"}:
            image = Image.new("RGB", (300, 350), "white")
            canvas.drawImage(ImageReader(image), 0, 0, width=300, height=350)
        if kind in {"native", "header_scan"}:
            canvas.drawString(20, 380, "RIEPILOGO PRESENZE MARZO 2024")
        if kind == "numeric":
            canvas.drawString(20, 350, "07:58 14:12")
        if kind == "native":
            canvas.drawString(20, 350, "01/03/2024 08:00 14:00")
        canvas.showPage()
    canvas.save()
    return stream.getvalue()


def extract(data: bytes) -> dict:
    return extract_document_pages(
        data,
        min_normal_score=0.72,
        min_score_delta=0.08,
        ocr=OcrOptions(enabled=True, engine="tesseract"),
    )


@pytest.fixture
def fake_tesseract(monkeypatch):
    calls = []
    monkeypatch.setattr(engine, "check_tesseract", lambda _options: "tesseract")

    def run(arguments, options, png=None):
        assert arguments[1] == 'stdin'
        with Image.open(BytesIO(png)) as image:
            calls.append(('stdin', image.size))
        return TSV

    monkeypatch.setattr(engine, "_run_tesseract", run)
    return calls


def test_mixed_pdf_keeps_native_text_page_numbers_coordinates_and_blank_pages(fake_tesseract):
    data = make_pdf("native", "scan", "blank")
    result = extract(data)
    assert len(fake_tesseract) == 1
    assert result["mode"] == "mixed"
    assert result["ocr_pages"] == 1
    assert result["has_text_layer"] is True
    assert [p["method"] for p in result["pages"]] == ["normal", "ocr", "blank"]
    assert "08:00 14:00" in result["text"]
    assert "07:58 14:12" in result["text"]
    assert result["layout"]["pages"][0] == extract_layout(data)["pages"][0]
    scan = result["layout"]["pages"][1]
    assert scan["lines"][0]["line_id"] == "p2_l1"
    assert scan["lines"][0]["text"] == "01/03/2024 07:58 14:12"
    assert scan["words"][0]["x0"] == 24.0
    assert scan["words"][0]["confidence"] == 91.5
    assert result["pages"][1]["ocr_confidence"] == 79.0
    assert fake_tesseract[0][0] == 'stdin'


def test_native_header_does_not_hide_scanned_body(fake_tesseract):
    result = extract(make_pdf("header_scan"))
    assert len(fake_tesseract) == 1
    assert result["pages"][0]["ocr_reason"] == "image_region_without_sufficient_text"
    assert "07:58" in result["text"]


def test_sideways_attendance_requires_recognizable_rotated_rows(monkeypatch):
    monkeypatch.setattr(engine, "check_tesseract", lambda _: "tesseract")
    def recognize(arguments, _options, png=None):
        with Image.open(BytesIO(png)) as image:
            upright = image.width > image.height
        tokens = ["Cartellino", "1 lun", "2 mar", "3 mer"] if upright else ["xx"] * 30
        records = [f"5\t1\t1\t1\t{i}\t1\t50\t{i * 80}\t50\t20\t40\t{word}"
                   for i, word in enumerate(tokens, 1)]
        return "\n".join([TSV.splitlines()[0], *records])
    monkeypatch.setattr(engine, "_run_tesseract", recognize)
    layout = extract(make_pdf("scan"))["layout"]["pages"][0]
    assert (layout["rotation_ccw"], layout["width"], layout["height"]) == (90, 400, 300)


def test_rotated_month_without_title_is_accepted_from_observed_day_sequence(monkeypatch):
    monkeypatch.setattr(engine, 'check_tesseract', lambda _: 'tesseract')
    monkeypatch.setattr(engine, 'likely_sideways', lambda _: True)
    calls = []
    def recognize(arguments, _options, png=None):
        with Image.open(BytesIO(png)) as image:
            upright = image.width > image.height
        calls.append(upright)
        tokens = ['1 lun','2 mar','3 mer','4 gio','5 ven','6 sab','7 dom','8 lun'] if upright else ['xx']*30
        return '\n'.join([TSV.splitlines()[0], *[
            f'5\t1\t1\t1\t{i}\t1\t50\t{i*80}\t50\t20\t60\t{word}' for i,word in enumerate(tokens,1)
        ]])
    monkeypatch.setattr(engine, '_run_tesseract', recognize)
    monkeypatch.setattr(engine, 'recover_period_cell', lambda _image,layout,_read:layout)
    result = extract_document_pages(make_pdf('scan'),min_normal_score=.72,min_score_delta=.08,
                                    ocr=OcrOptions(enabled=True, engine="tesseract",region_ocr=False))
    layout=result['layout']['pages'][0]
    assert layout['rotation_ccw']==90
    assert '8 lun' in result['text']
    assert calls == [True, True]  # preview and confirmed full pass, no sideways full OCR


@pytest.mark.parametrize('confidence,expected_calls,accepted',[(95,1,True),(40,2,False)])
def test_adaptive_orientation_direct_pass_and_legacy_fallback(monkeypatch, confidence, expected_calls, accepted):
    from core.documents.ocr_profile import capture_profiles
    monkeypatch.setattr(engine,'check_tesseract',lambda _: 'tesseract')
    monkeypatch.setattr(engine,'likely_sideways',lambda _:True)
    monkeypatch.setattr(engine,'sideways_candidates',lambda _:((90,270),'test_left_anchor',True))
    monkeypatch.setattr(engine,'recover_period_cell',lambda _image,layout,_read:layout)
    calls=[]
    def recognize(arguments,_options,png=None):
        with Image.open(BytesIO(png)) as image:
            calls.append(image.size)
        tokens=['1 lun','2 mar','3 mer','4 gio','5 ven','6 sab','7 dom','8 lun']
        return '\n'.join([TSV.splitlines()[0],*[f'5\t1\t1\t1\t{i}\t1\t50\t{i*80}\t50\t20\t{confidence}\t{word}' for i,word in enumerate(tokens,1)]])
    monkeypatch.setattr(engine,'_run_tesseract',recognize)
    opt=OcrOptions(enabled=True,engine='tesseract',orientation_strategy='adaptive',region_ocr=False,deskew=False,preprocess=False)
    with capture_profiles('synthetic') as profiles:
        result=extract_document_pages(make_pdf('scan'),min_normal_score=.72,min_score_delta=.08,ocr=opt)
    assert result['layout']['pages'][0]['rotation_ccw']==90
    assert len(calls)==expected_calls
    assert profiles[1]['orientation_direct_accepted'] is accepted
    assert profiles[1]['orientation_fallback'] is not accepted
    assert '8 lun' in result['text']


def test_adaptive_orientation_mixed_pages_do_not_share_a_rotation(monkeypatch):
    from core.documents.ocr_profile import capture_profiles
    checks=iter((True,False))
    monkeypatch.setattr(engine,'check_tesseract',lambda _: 'tesseract')
    monkeypatch.setattr(engine,'likely_sideways',lambda _:next(checks))
    monkeypatch.setattr(engine,'sideways_candidates',lambda _:((90,270),'test_left_anchor',True))
    monkeypatch.setattr(engine,'recover_period_cell',lambda _image,layout,_read:layout)
    tokens=['1 lun','2 mar','3 mer','4 gio','5 ven','6 sab','7 dom','8 lun']
    tsv='\n'.join([TSV.splitlines()[0],*[f'5\t1\t1\t1\t{i}\t1\t50\t{i*80}\t50\t20\t95\t{word}' for i,word in enumerate(tokens,1)]])
    monkeypatch.setattr(engine,'_run_tesseract',lambda *_:tsv)
    opt=OcrOptions(enabled=True,engine='tesseract',orientation_strategy='adaptive',region_ocr=False,deskew=False,preprocess=False)
    with capture_profiles() as profiles:
        result=extract_document_pages(make_pdf('scan','scan'),min_normal_score=.72,min_score_delta=.08,ocr=opt)
    assert [p.get('rotation_ccw',0) for p in result['layout']['pages']]==[90,0]
    assert [profiles[n]['inferences'] for n in (1,2)]==[1,1]


@pytest.mark.parametrize("kind", ["native", "numeric"])
def test_short_native_pdf_needs_no_tesseract(monkeypatch, kind):
    monkeypatch.setattr(engine, "check_tesseract", lambda _: pytest.fail("unexpected OCR"))
    result = extract(make_pdf(kind))
    assert result["ocr_pages"] == 0
    assert result["mode"] == "normal"


def test_scanned_artifact_records_original_text_layer_and_layout(tmp_path, fake_tesseract):
    result = extract_and_write(
        make_pdf("scan"),
        {"file_id": "local::scan", "employee": "Test"},
        str(tmp_path),
        0.72,
        0.08,
        OcrOptions(enabled=True, engine="tesseract"),
    )
    assert result["status"] == "success"
    assert result["has_text_layer"] is False
    payload = json.loads((tmp_path / result["doc_json"]).read_text(encoding="utf-8"))
    assert payload["extraction"]["selected_mode"] == "ocr"
    assert payload["extraction"]["pages"][0]["method"] == "ocr"
    assert payload["document"]["full_text"] == "01/03/2024 07:58 14:12"
    assert payload["layout"]["pages"][0]["lines"][0]["line_id"] == "p1_l1"


@pytest.mark.parametrize("failure", ["ocr_timeout", "ocr_missing_languages", "ocr_unavailable"])
def test_failed_scanned_page_keeps_surrounding_native_pages(tmp_path, monkeypatch, failure):
    def fail(_options):
        raise OcrError(failure)

    monkeypatch.setattr(engine, "check_tesseract", fail)
    result = extract_and_write(
        make_pdf("native", "scan", "native"),
        {"file_id": "local::mixed"},
        str(tmp_path),
        0.72,
        0.08,
        OcrOptions(enabled=True, engine="tesseract"),
    )
    assert result["status"] == "success"
    assert result["page_errors"] == [{"page_no": 2, "error": f"OcrError: {failure}"}]
    doc = json.loads((tmp_path / result["doc_json"]).read_bytes())
    assert [p["method"] for p in doc["extraction"]["pages"]] == ["normal", "blank", "normal"]
    assert doc["layout"]["pages"][2]["lines"][0]["line_id"] == "p3_l1"


def test_disabled_ocr_retains_missing_text_layer_behavior(tmp_path):
    result = extract_and_write(make_pdf("scan"), {"file_id": "scan"}, str(tmp_path), 0.72, 0.08)
    assert result["reason"] == "missing_text_layer"


def test_empty_ocr_output_is_not_a_success(monkeypatch, fake_tesseract):
    monkeypatch.setattr(engine, "raster_is_blank", lambda _: False)
    monkeypatch.setattr(engine, "_run_tesseract", lambda *_: TSV.splitlines()[0] + "\n")
    with pytest.raises(OcrError, match="ocr_empty_page"):
        extract(make_pdf("scan"))


def test_empty_ocr_on_white_scan_is_blank_without_losing_native_page(monkeypatch, fake_tesseract):
    monkeypatch.setattr(engine, "_run_tesseract", lambda *_: TSV.splitlines()[0] + "\n")
    result = extract(make_pdf("native", "scan"))
    assert result["pages"][1]["method"] == "blank"
    assert result["pages"][1]["error"] is None
    assert "08:00" in result["text"]


def test_optional_header_timeout_preserves_recognized_body(monkeypatch, fake_tesseract):
    monkeypatch.setattr(engine, "_attendance_rows", lambda _: 3)

    def timeout(*_):
        raise OcrError("ocr_timeout")

    monkeypatch.setattr(engine, "recover_period_cell", timeout)
    result = extract(make_pdf("scan"))
    assert "07:58" in result["text"]
    assert result["pages"][0]["error"] is None


def test_tsv_keeps_literal_quotes_and_rejects_invalid_output():
    result = engine.layout_from_tsv(
        TSV.replace("01/03/2024", '"marzo"'),
        page_no=4,
        width=300,
        height=400,
        image_size=(1200, 1600),
        origin=(10, 20),
    )
    assert result["words"][0]["text"] == '"marzo"'
    assert result["words"][0]["x0"] == 35
    assert result["words"][0]["y0"] == 70
    with pytest.raises(OcrError, match="ocr_invalid_output"):
        engine.layout_from_tsv("nonsense", page_no=1, width=1, height=1, image_size=(1, 1))


def test_tesseract_timeout_and_thread_limit(monkeypatch):
    def timeout(arguments, **kwargs):
        assert kwargs["env"]["OMP_THREAD_LIMIT"] == "1"
        assert kwargs["timeout"] == 12
        assert kwargs.get("shell", False) is False
        raise subprocess.TimeoutExpired(arguments, 12)

    monkeypatch.setattr(engine.subprocess, "run", timeout)
    with pytest.raises(OcrError, match="ocr_timeout"):
        engine._run_tesseract(["tesseract"], OcrOptions(timeout_seconds=12))


def test_missing_language_fails_even_if_tesseract_can_run(monkeypatch):
    engine.check_tesseract.cache_clear()
    monkeypatch.setattr(engine.shutil, "which", lambda _: "tesseract")
    monkeypatch.setattr(engine, "_run_tesseract", lambda *_: "List of languages (1):\neng\n")
    with pytest.raises(OcrError, match="ocr_missing_languages: ita"):
        engine.check_tesseract(OcrOptions(enabled=True, engine="tesseract"))
    engine.check_tesseract.cache_clear()


def test_oversized_page_reduces_render_resolution(fake_tesseract):
    result = extract_document_pages(
        make_pdf("scan"),
        min_normal_score=0.72,
        min_score_delta=0.08,
        ocr=OcrOptions(enabled=True, engine="tesseract", dpi=600, max_pixels=1_000_000),
    )
    _, (width, height) = fake_tesseract[0]
    assert width * height <= 1_000_000
    assert result["ocr_pages"] == 1


def test_oversized_page_is_rejected_before_render(monkeypatch):
    monkeypatch.setattr(engine, "check_tesseract", lambda _: "tesseract")
    page = SimpleNamespace(width=1000000, height=1000000, page_number=1)
    with pytest.raises(OcrError, match="ocr_page_too_large"):
        engine.recognize_page(page, OcrOptions())


@pytest.mark.parametrize(
    "values",
    [
        {"enabled": "false"},
        {"dpi": 0},
        {"dpi": True},
        {"psm": 0},
        {"timeout_seconds": float("nan")},
        {"timeout_seconds": -1},
        {"max_pixels": 0},
        {"language": ""},
        {"executable": None},
        {"auto_orient": "false"},
        {"deskew": 1},
        {"region_ocr": None},
    ],
)
def test_invalid_ocr_settings_fail_early(values):
    with pytest.raises(ValueError):
        OcrOptions(**values)


def test_ocr_profile_counts_attempts_without_changing_canonical_layout(fake_tesseract):
    from core.documents.ocr_profile import capture_profiles
    from core.tools.benchmark_metrics import summarize_profiles
    data = make_pdf('native', 'scan', 'blank')
    baseline = extract(data)
    with capture_profiles('synthetic-document') as pages:
        result = extract(data)
    assert result == baseline  # profiling is strictly out-of-band
    assert set(pages) == {2}
    page = pages[2]
    assert page['status'] == 'success' and page['elapsed_seconds'] > 0
    assert page['phases']['rasterization'] > 0
    assert page['calls'][0]['purpose'] == 'primary'
    call = page['calls'][0]
    assert call['document_id'] == 'synthetic-document' and call['page_no'] == 2
    assert call['call_no'] == 1 and call['dpi'] > 0 and call['orientation_ccw'] == 0
    assert call['region']['bbox'] == [0, 0, call['width_px'], call['height_px']]
    assert call['elapsed_ms'] > 0 and call['worker_pid'] > 0
    assert page['calls'][0]['phases']['png_encode'] > 0
    assert 'tesseract_subprocess' in page['calls'][0]['phases']
    summary = summarize_profiles(pages.values())
    assert summary['ocr_calls'] == 1 and summary['ocr_pages_attempted'] == 1
    assert summary['page_p95_seconds'] == page['elapsed_seconds']
    assert summary['page_latency_ms']['p99'] == page['elapsed_ms']
    assert summary['page_latency_ms']['count'] == 1


def test_ocr_profile_keeps_failed_inference(monkeypatch, fake_tesseract):
    from core.documents.ocr_profile import capture_profiles
    def fail(*_):
        raise OcrError('ocr_timeout')
    monkeypatch.setattr(engine, '_run_tesseract', fail)
    with capture_profiles() as pages:
        result = extract(make_pdf('native', 'scan'))
    assert result['page_errors'] and pages[2]['status'] == 'failed'
    assert pages[2]['calls'][0]['status'] == 'failed'
    assert pages[2]['calls'][0]['timeout'] is True
    from core.documents.ocr_metrics import summarize_profiles
    summary = summarize_profiles(pages.values())
    assert summary['ocr_pages_failed'] == summary['failed_calls'] == summary['timeout_calls'] == 1
    assert summary['engine_stages_ms'] == {}  # Tesseract cannot expose these measurements
    assert 'tesseract_subprocess' in pages[2]['calls'][0]['phases']


@pytest.mark.parametrize('config, threads', [
    ({'enabled': True}, 2),
    ({'enabled': True, 'engine': 'rapidocr', 'gpu': False}, 2),
    ({'enabled': True, 'threads': 1}, 1),
    ({'enabled': True, 'threads': 4}, 4),
    ({'enabled': True, 'engine': 'tesseract'}, 1),
    ({'enabled': True, 'gpu': True}, 1),
    ({}, 1),
])
def test_medium_cpu_default_is_scoped_to_ordinary_extract(tmp_path, config, threads):
    from core.config import PipelineConfig
    from core.pipeline.steps import build_extract_documents_options
    original = dict(config)
    block = PipelineConfig(tmp_path/'config.json', tmp_path, 'block', tmp_path, '',
                           {'extract_documents': {'workers': 4, 'extract_workers': 2, 'ocr': config}})
    options = build_extract_documents_options(block, False)
    assert options.extract_workers == 2 and options.ocr.threads == threads
    assert options.ocr.inter_op_threads == 1 and options.ocr.timeout_seconds == 120
    assert config == original
    assert OcrOptions(**config).threads == original.get('threads', 1)


def test_medium_local_sha_preflight_and_fingerprint(monkeypatch, tmp_path):
    from core.documents import offline_sources, rapid_ocr, versioning
    from core.pipeline.fingerprints import file_digest
    from core.punch_coverage.benchmarks.full_ocr_pilot_plan import model_seals

    monkeypatch.setenv('NURSIND_OCR_WEIGHTS', str(tmp_path))
    paths = offline_sources.medium_paths()
    options = SimpleNamespace(ocr=OcrOptions(enabled=True), min_normal_score=.72, min_score_delta=.08)
    previous = versioning.extraction_signature(options)
    for role, path in paths.items():
        assert path.parent == tmp_path
        assert path.name == f'PP-OCRv6_{role}_medium.onnx'
        path.write_bytes(b'wrong')
        with pytest.raises(RuntimeError, match=path.name):
            offline_sources.require_local_models()
        current = versioning.extraction_signature(options)
        assert current != previous
        previous = current
        monkeypatch.setitem(offline_sources.MEDIUM_WEIGHTS, role, file_digest(path))
    assert model_seals() == {p.name: file_digest(p) for p in paths.values()}
    paths['rec'].write_bytes(b'changed')
    with pytest.raises(RuntimeError, match=paths['rec'].name):
        model_seals()
    assert rapid_ocr.MODEL == 'PP-OCRv6-medium'


def test_medium_model_parameters_and_wrong_provider(monkeypatch, tmp_path):
    api = pytest.importorskip('rapidocr')
    from core.documents import offline_sources, rapid_ocr
    paths = {part: tmp_path / part for part in ('det', 'rec')}
    monkeypatch.setattr(offline_sources, 'require_local_models', lambda: paths)

    def fake(*, params):
        for part in ('Det', 'Rec'):
            assert params[part+'.model_path'] == str(paths[part.lower()])
            assert params[part+'.model_type'] == api.ModelType.MEDIUM
            assert params[part+'.ocr_version'] == api.OCRVersion.PPOCRV6
        assert params['Rec.lang_type'] == api.LangRec.CH
        assert params['Global.use_cls'] is False
        session = SimpleNamespace(get_providers=lambda: ['CPUExecutionProvider'])
        component = SimpleNamespace(session=SimpleNamespace(session=session))
        return SimpleNamespace(_load_det_model=lambda: component, _load_rec_model=lambda: component)

    monkeypatch.setattr(api, 'RapidOCR', fake)
    with pytest.raises(RuntimeError, match='CUDAExecutionProvider'):
        rapid_ocr.make_engine(True, 1)


def test_medium_offline_in_memory(monkeypatch):
    pytest.importorskip('rapidocr')
    import numpy as np
    from PIL import ImageDraw, ImageFont
    from rapidocr.utils.download_file import DownloadFile
    from core.documents import offline_sources, rapid_ocr
    if not all(path.is_file() for path in offline_sources.medium_paths().values()):
        pytest.skip('Local RapidOCR weights required')
    monkeypatch.setattr(DownloadFile, 'run', lambda *_: pytest.fail('implicit download'))
    model = rapid_ocr.make_engine(False, 2)
    with Image.new('RGB', (640, 130), 'white') as image:
        ImageDraw.Draw(image).text((40, 30), 'MARZO 2024', font=ImageFont.load_default(size=48), fill='black')
        result = model(np.asarray(image)[:, :, ::-1].copy(), use_cls=False)
    assert '2024' in ' '.join(text for text, *_ in rapid_ocr.readings(result))


@pytest.mark.parametrize('stall', [False, True])
def test_medium_worker_rejects_stale_reply_and_reports_timeout(monkeypatch, caplog, stall):
    from core.documents import rapid_ocr
    proc = SimpleNamespace(pid=123, is_alive=lambda: True, terminate=lambda: None, join=lambda **kw: None)
    conn = SimpleNamespace(close=lambda: None, poll=lambda _: not stall,
                           recv=lambda: ('ok', [], {'ocr_model': 'PP-OCRv5-mobile-latin'}))
    monkeypatch.setattr(rapid_ocr, '_worker', ((False, 1, 1), proc, conn))
    monkeypatch.setattr(rapid_ocr, 'send_request', lambda *args, **kw: None)
    times = iter((0, 0, 15, 15, 30, 30))
    monkeypatch.setattr(rapid_ocr, 'monotonic', lambda: next(times))
    options = OcrOptions(enabled=True, timeout_seconds=30)
    error = 'rapidocr_timeout' if stall else 'unexpected worker model'
    with Image.new('RGB', (12, 12)) as image, caplog.at_level('INFO'), pytest.raises(OcrError, match=error):
        rapid_ocr.recognize(image, options, page_no=1, width=12, height=12, origin=(0, 0))
    assert rapid_ocr._worker is None
    if stall:
        assert 'waiting for inference | elapsed=15.0s' in caplog.text
        assert 'model=PP-OCRv6-medium page=1 | timeout=30s elapsed=30.0s | fallback=False' in caplog.text


def test_rapidocr_worker_reports_cold_and_warm_separately(monkeypatch):
    from core.documents import rapid_ocr
    from collections import deque
    with Image.new('RGB', (40, 40)) as image:
        data = BytesIO()
        image.save(data, format='PNG')
    requests = deque([data.getvalue(), data.getvalue(), b''])
    responses = []
    initialized = []
    def make(*settings):
        initialized.append(settings)
        def run(_, *, use_cls):
            assert use_cls is False
            return SimpleNamespace(boxes=None, txts=None, elapse_list=[.1, .2, .3])
        return run
    monkeypatch.setattr(rapid_ocr,'make_engine',make)
    conn = SimpleNamespace(recv_bytes=requests.popleft,send=responses.append,close=lambda:None)
    rapid_ocr._serve(conn, False, 2, 1)
    assert initialized == [(False,2,1)] and len(responses) == 2
    cold, warm = [response[2] for response in responses]
    assert cold['cold_model'] and not warm['cold_model']
    assert cold['ocr_model'] == warm['ocr_model'] == 'PP-OCRv6-medium'
    assert cold['ocr_input_profile'] == warm['ocr_input_profile'] == 'extract_documents_raster_v1'
    assert 'model_init' in cold['worker_phases'] and 'model_init' not in warm['worker_phases']
    assert all({'png_decode','inference','reading_conversion'} <= result['worker_phases'].keys() for result in (cold,warm))
    assert cold['engine_stages_seconds'] == {'detection': .1, 'classification': None, 'recognition': .3}
    assert warm['ocr_worker_pid'] == cold['ocr_worker_pid']


def test_ocr_runtime_budget_and_lossless_transport_config(caplog, monkeypatch):
    from core.documents.ocr_options import log_runtime_budget
    import logging
    monkeypatch.setattr('core.documents.ocr_options.os.cpu_count',lambda:4)
    options=OcrOptions(enabled=True,threads=2,inter_op_threads=1,png_compression=1,dpi=250)
    with caplog.at_level(logging.INFO):
        settings=log_runtime_budget(options,4)
    assert settings['intra_op_threads']==2 and settings['dpi']==250 and settings['png_compression']==1
    assert 'oversubscription' in caplog.text
    assert settings['requested_model'] == 'PP-OCRv6-medium'
    assert 'model=PP-OCRv6-medium fallback=False' in caplog.text
    for opts in ({'inter_op_threads':0},{'png_compression':10},{'threads':33}):
        with pytest.raises(ValueError):
            OcrOptions(**opts)
    with Image.new('RGB',(16,16),'white') as raster:
        raster.putpixel((8,8),(3,2,1))
        buffers=[BytesIO(),BytesIO()]
        for buffer,level in zip(buffers,(1,6)):
            raster.save(buffer,format='PNG',compress_level=level)
        with Image.open(buffers[0]) as low,Image.open(buffers[1]) as standard:
            assert low.tobytes()==standard.tobytes()==raster.tobytes()


def test_ocr_options_legacy_windows_spawn_payload_retains_field_identity():
    from dataclasses import fields
    import pickle
    options=OcrOptions(enabled=True,engine='tesseract',threads=2,language='ita',dpi=250,
                       orientation_strategy='adaptive',region_strategy='adaptive',inter_op_threads=2,png_compression=1)
    names=[field.name for field in fields(options)]
    old=names[:18]
    # Simulate the frozen dataclass positional states from original and
    # intermediate code versions used by a still-running Windows coordinator.
    m4=old[:5]+['inter_op_threads','png_compression']+old[5:]
    transitional=list(m4)
    transitional.insert(transitional.index('auto_orient')+1,'orientation_strategy')
    for fields_ in (old,m4,transitional,transitional+['region_strategy'],names):
        restored=object.__new__(OcrOptions)
        restored.__setstate__([getattr(options,k) for k in fields_])
        assert restored.engine=='tesseract' and restored.dpi==250 and restored.language=='ita' and restored.threads==2
        assert restored.orientation_strategy==('adaptive' if 'orientation_strategy' in fields_ else 'legacy')
        assert restored.region_strategy==('adaptive' if 'region_strategy' in fields_ else 'legacy')
    assert pickle.loads(pickle.dumps(options))==options


def test_operational_profiling_only_records_new_ocr_and_preserves_artifacts(tmp_path, monkeypatch, fake_tesseract):
    from dataclasses import replace
    from concurrent.futures import ThreadPoolExecutor
    from pathlib import Path
    from test_document_tasks import prepare
    from core.documents import task_runtime
    from core.documents.runtime import run_extraction

    monkeypatch.setattr(task_runtime, 'ProcessPoolExecutor', ThreadPoolExecutor)
    _, options = prepare(tmp_path, make_pdf('native', 'scan'))
    options = replace(options, profile_ocr=True, ocr=OcrOptions(enabled=True, engine='tesseract'))
    report = run_extraction(options, auto_load_creds=False, return_report=True)
    assert report['stats']['succeeded'] == 1
    out = Path(options.out)
    artifact = out / report['items'][0]['doc_json']
    before = artifact.read_bytes()
    summaries = list((out / 'ocr_profiles').glob('*/summary.json'))
    assert len(summaries) == 1
    first = json.loads(summaries[0].read_bytes())
    assert first['status'] == 'success'
    assert first['ocr_profile']['ocr_pages_attempted'] == first['ocr_profile']['ocr_calls'] == 1
    assert first['pages_executed'] == 2
    assert first['resources']['samples'] >= 2
    previous_calls = len(fake_tesseract)
    unprofiled = run_extraction(replace(options, profile_ocr=False), auto_load_creds=False, return_report=True)
    assert unprofiled['stats']['skipped_included'] == 1
    resumed = run_extraction(replace(options, ocr=replace(options.ocr, threads=2)), auto_load_creds=False, return_report=True)
    assert resumed['stats']['skipped_included'] == 1
    assert len(fake_tesseract) == previous_calls
    assert artifact.read_bytes() == before
    new_summary, = set((out / 'ocr_profiles').glob('*/summary.json')) - set(summaries)
    second = json.loads(new_summary.read_bytes())
    assert second['status'] == 'success'
    assert second['ocr_profile']['ocr_calls'] == second['pages_executed'] == 0
    assert second['documents_reused'] >= 1


def test_missing_profile_sidecar_is_a_partial_diagnostic(tmp_path):
    from core.documents.ocr_profile_io import publish_profile_summary
    output = publish_profile_summary(tmp_path, stats={}, wall_seconds=1., resources=None, expected_ranges=1)
    summary = json.loads(open(output, encoding='utf-8').read())
    assert summary['status'] == 'partial'
    assert summary['expected_ranges'] == 1 and summary['range_reports'] == 0


def test_adaptive_regional_cache_reuses_only_equivalent_rapidocr_crop(monkeypatch):
    from core.documents import rapid_ocr
    from core.documents.ocr_profile import capture_profiles
    calls=[]
    def recognize(raster,options,**kwargs):
        calls.append(raster.size)
        return engine.layout_from_tsv(TSV,page_no=kwargs['page_no'],width=kwargs['width'],height=kwargs['height'],image_size=raster.size,origin=kwargs['origin'])
    def recover(layout,read,**kwargs):
        a=read((10,20,110,100),6,'',False)
        b=read((10,20,110,100),7,'012345',False)
        assert a==b and a is not b
        return layout
    monkeypatch.setattr(rapid_ocr,'recognize',recognize)
    monkeypatch.setattr(engine,'recover_table_regions',recover)
    options=OcrOptions(enabled=True,engine='rapidocr',fallback=False,auto_orient=False,deskew=False,preprocess=False,region_strategy='adaptive')
    with capture_profiles() as profiles:
        result=extract_document_pages(make_pdf('scan'),min_normal_score=.72,min_score_delta=.08,ocr=options)
    assert result['ocr_pages']==1 and len(calls)==2
    assert profiles[1]['regional_cache_hits']==1 and profiles[1]['regional_attempts']==1
